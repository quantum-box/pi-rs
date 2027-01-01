//! Port of Pi's `subagent/`: delegate tasks to agents that run in their own
//! process with their own context window.
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{
    CancellationToken, Extension, ExtensionResult, ExtensionState, LifecycleEvent, Outcome, Tool,
    ToolContext, ToolHost, ToolSpec, UiRequest, UiResponse,
};
use pi_rs_extensions::{ExecOptions, exec_command};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::Host;

const MAX_PARALLEL_TASKS: usize = 8;
const MAX_CONCURRENCY: usize = 4;
/// Each agent's answer is cut to this before it reaches the parent's context.
const OUTPUT_CAP: usize = 50 * 1024;
/// A task travels as one command-line argument.
const TASK_CAP: usize = 100 * 1024;

/// Extensions a child must not inherit from settings: it cannot delegate
/// again, has no one to ask, and must not run `!{...}` found in its task.
const CHILD_DISABLED: &[&str] = &[
    "agy",
    "inline-bash",
    "notify",
    "question",
    "questionnaire",
    "subagent",
];

pub struct Subagent {
    tool: Arc<SubagentTool>,
}

impl Subagent {
    pub fn new(host: &Host) -> Self {
        Self {
            tool: Arc::new(SubagentTool {
                model: Mutex::new((host.provider.clone(), host.model.clone())),
                host: host.clone(),
            }),
        }
    }
}

#[async_trait]
impl Extension for Subagent {
    fn id(&self) -> &str {
        "subagent"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![self.tool.clone()]
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    fn handles_model_selection(&self) -> bool {
        true
    }

    /// Children follow the model the session is switched to.
    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        if let LifecycleEvent::ModelSelect { model, .. } = event
            && let (Some(provider), Some(id)) = (model["provider"].as_str(), model["id"].as_str())
        {
            *self.tool.model.lock().expect("subagent model") = (provider.into(), id.into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Scope {
    #[default]
    User,
    Project,
    Both,
}

#[derive(Deserialize)]
struct Task {
    agent: String,
    task: String,
    #[serde(default)]
    cwd: Option<String>,
}

#[derive(Deserialize)]
struct Arguments {
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    task: Option<String>,
    #[serde(default)]
    tasks: Vec<Task>,
    #[serde(default)]
    chain: Vec<Task>,
    #[serde(default, rename = "agentScope")]
    scope: Scope,
    #[serde(default)]
    cwd: Option<String>,
}

#[derive(Debug, PartialEq)]
enum Mode {
    Single,
    Parallel,
    Chain,
}

struct Agent {
    name: String,
    description: String,
    tools: Vec<String>,
    model: Option<String>,
    prompt: String,
    project: bool,
    path: PathBuf,
}

/// `None` for a file without the required `name` and `description`, so one bad
/// file does not hide the others.
fn parse_agent(text: &str, project: bool, path: PathBuf) -> Option<Agent> {
    let rest = text.strip_prefix("---")?;
    let (frontmatter, body) = rest.split_once("\n---")?;
    let meta: serde_yaml::Value = serde_yaml::from_str(frontmatter).ok()?;
    let text_of = |key: &str| meta.get(key).and_then(|value| value.as_str());
    let tools: Vec<String> = match meta.get("tools") {
        Some(serde_yaml::Value::String(list)) => list.split(',').map(str::to_owned).collect(),
        Some(serde_yaml::Value::Sequence(list)) => list
            .iter()
            .filter_map(|tool| tool.as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    };
    Some(Agent {
        name: text_of("name")?.to_owned(),
        description: text_of("description")?.to_owned(),
        tools: tools
            .iter()
            .map(|tool| tool.trim().to_owned())
            .filter(|tool| !tool.is_empty())
            .collect(),
        model: text_of("model").map(str::to_owned),
        prompt: body.trim().to_owned(),
        project,
        path,
    })
}

fn load_agents(directory: &Path, project: bool, agents: &mut Vec<Agent>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    let mut paths: Vec<_> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "md"))
        .collect();
    paths.sort();
    for path in paths {
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        if let Some(agent) = parse_agent(&text, project, path) {
            // Read later, so a project agent replaces a user agent.
            agents.retain(|other| other.name != agent.name);
            agents.push(agent);
        }
    }
}

fn project_agents_directory(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .map(|directory| directory.join(".pi").join("agents"))
        .find(|candidate| candidate.is_dir())
}

fn available(agents: &[Agent]) -> String {
    if agents.is_empty() {
        return "none".into();
    }
    agents
        .iter()
        .map(|agent| {
            let source = if agent.project { "project" } else { "user" };
            format!("{} ({source}): {}", agent.name, agent.description)
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn capped(mut output: String) -> String {
    if output.len() <= OUTPUT_CAP {
        return output;
    }
    let mut end = OUTPUT_CAP;
    while !output.is_char_boundary(end) {
        end -= 1;
    }
    let dropped = output.len() - end;
    output.truncate(end);
    output.push_str(&format!("\n\n[Output truncated: {dropped} bytes omitted.]"));
    output
}

struct SubagentTool {
    host: Host,
    model: Mutex<(String, String)>,
}

impl SubagentTool {
    fn discover(&self, scope: Scope) -> Vec<Agent> {
        let mut agents = Vec::new();
        if scope != Scope::Project {
            load_agents(&self.host.agent_dir.join("agents"), false, &mut agents);
        }
        if scope != Scope::User
            && let Some(directory) = project_agents_directory(&self.host.workspace)
        {
            load_agents(&directory, true, &mut agents);
        }
        agents
    }

    /// The child's command line. `prompt_file` holds the agent's instructions.
    fn child_arguments(
        &self,
        agent: &Agent,
        task: &str,
        cwd: &Path,
        prompt_file: Option<&Path>,
    ) -> Vec<String> {
        let (provider, model) = self.model.lock().expect("subagent model").clone();
        let mut arguments = vec!["--print".to_owned(), "--no-session".to_owned()];
        arguments.extend(["--provider".into(), provider.clone()]);
        arguments.extend(["--model".into(), agent.model.clone().unwrap_or(model)]);
        if provider == self.host.provider
            && let Some(endpoint) = &self.host.endpoint
        {
            arguments.extend(["--endpoint".into(), endpoint.clone()]);
        }
        // Project trust covers the workspace, not a directory outside it.
        let inside = cwd
            .canonicalize()
            .ok()
            .zip(self.host.workspace.canonicalize().ok())
            .is_some_and(|(cwd, workspace)| cwd.starts_with(workspace));
        let trust = if self.host.trusted && inside {
            "--trust"
        } else {
            "--no-trust"
        };
        arguments.push(trust.into());
        arguments.extend(self.host.arguments.iter().cloned());
        for disabled in CHILD_DISABLED {
            arguments.extend(["--disable-extension".into(), (*disabled).into()]);
        }
        // An agent's own list replaces the session's, as upstream's does.
        if !agent.tools.is_empty() {
            arguments.extend(["--tools".into(), agent.tools.join(",")]);
        } else if let Some(tools) = &self.host.tools {
            arguments.extend(["--tools".into(), tools.clone()]);
        }
        if let Some(path) = prompt_file {
            arguments.extend([
                "--append-system-prompt".into(),
                path.to_string_lossy().into_owned(),
            ]);
        }
        arguments.push(format!("Task: {task}"));
        arguments
    }

    /// The agent's final answer, or why there is none.
    async fn run_one(
        &self,
        agents: &[Agent],
        task: &Task,
        text: &str,
        cancellation: CancellationToken,
    ) -> Result<String, String> {
        let agent = agents
            .iter()
            .find(|agent| agent.name == task.agent)
            .ok_or_else(|| {
                format!(
                    "Unknown agent: \"{}\". Available agents: {}.",
                    task.agent,
                    available(agents)
                )
            })?;
        if text.len() > TASK_CAP {
            return Err(format!("Task exceeds {TASK_CAP} bytes"));
        }
        let cwd = self.host.workspace.join(task.cwd.as_deref().unwrap_or("."));
        let prompt = if agent.prompt.is_empty() {
            None
        } else {
            let file = tempfile::Builder::new()
                .prefix("pi-subagent-")
                .suffix(".md")
                .tempfile()
                .and_then(|file| std::fs::write(file.path(), &agent.prompt).map(|()| file))
                .map_err(|error| format!("could not write the agent prompt: {error}"))?;
            Some(file)
        };
        let arguments = self.child_arguments(
            agent,
            text,
            &cwd,
            prompt.as_ref().map(tempfile::NamedTempFile::path),
        );
        // The host drops this future on cancellation. The child runs in its own
        // task so it is still interrupted and can stop the commands it started.
        let stop = cancellation.child_token();
        let _stop_on_drop = stop.clone().drop_guard();
        let program = self.host.program.to_string_lossy().into_owned();
        let run = tokio::spawn(async move {
            let _prompt = prompt;
            let options = ExecOptions {
                cancellation: Some(stop),
                max_buffer: Some(8 * 1024 * 1024),
                interrupt: true,
                ..Default::default()
            };
            exec_command(&program, &arguments, &cwd, &options).await
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
        if run.killed {
            return Err("Subagent was aborted".into());
        }
        if run.code != 0 {
            let detail = if run.stderr.trim().is_empty() {
                run.stdout.trim()
            } else {
                run.stderr.trim()
            };
            return Err(capped(format!("exit code {}: {detail}", run.code)));
        }
        Ok(capped(run.stdout.trim().to_owned()))
    }

    /// Project agents are written by the repository, so an untrusted one needs
    /// the user's word. The model cannot switch this off.
    async fn approve(
        &self,
        agents: &[Agent],
        tasks: &[Task],
        host: &Arc<dyn ToolHost>,
    ) -> Result<bool, String> {
        if self.host.trusted {
            return Ok(true);
        }
        let mut sources: Vec<String> = agents
            .iter()
            .filter(|agent| agent.project && tasks.iter().any(|task| task.agent == agent.name))
            .map(|agent| format!("- {}: {}", agent.name, agent.path.display()))
            .collect();
        if sources.is_empty() {
            return Ok(true);
        }
        if !host.has_ui() {
            return Ok(false);
        }
        sources.sort();
        let response = host
            .ui(UiRequest::Confirm {
                title: "Run project-local agents?".into(),
                message: format!(
                    "Sources:\n{}\n\nProject agents are repo-controlled. Only continue for trusted repositories.",
                    sources.join("\n")
                ),
                timeout: None,
            })
            .await?;
        Ok(response == UiResponse::Confirmed(true))
    }

    async fn run(
        &self,
        arguments: Arguments,
        context: &ToolContext,
        host: Option<&Arc<dyn ToolHost>>,
    ) -> Result<String, String> {
        let agents = self.discover(arguments.scope);
        let single = arguments.agent.is_some() && arguments.task.is_some();
        let modes = [
            single,
            !arguments.tasks.is_empty(),
            !arguments.chain.is_empty(),
        ];
        if modes.iter().filter(|mode| **mode).count() != 1 {
            return Err(format!(
                "Invalid parameters. Provide exactly one mode.\nAvailable agents: {}",
                available(&agents)
            ));
        }
        let (mode, tasks) = if !arguments.chain.is_empty() {
            (Mode::Chain, arguments.chain)
        } else if !arguments.tasks.is_empty() {
            (Mode::Parallel, arguments.tasks)
        } else {
            (
                Mode::Single,
                vec![Task {
                    agent: arguments.agent.unwrap_or_default(),
                    task: arguments.task.unwrap_or_default(),
                    cwd: arguments.cwd,
                }],
            )
        };
        if mode == Mode::Parallel && tasks.len() > MAX_PARALLEL_TASKS {
            return Err(format!(
                "Too many parallel tasks ({}). Max is {MAX_PARALLEL_TASKS}.",
                tasks.len()
            ));
        }
        let approved = match host {
            Some(host) => self.approve(&agents, &tasks, host).await?,
            None => {
                self.host.trusted
                    || !tasks.iter().any(|task| {
                        agents
                            .iter()
                            .any(|agent| agent.project && agent.name == task.agent)
                    })
            }
        };
        if !approved {
            return Ok("Canceled: project-local agents not approved.".into());
        }
        let cancellation = &context.cancellation;
        match mode {
            Mode::Single => {
                self.run_one(&agents, &tasks[0], &tasks[0].task, cancellation.clone())
                    .await
            }
            Mode::Chain => {
                let mut previous = String::new();
                for (index, task) in tasks.iter().enumerate() {
                    let text = task.task.replace("{previous}", &previous);
                    previous = self
                        .run_one(&agents, task, &text, cancellation.clone())
                        .await
                        .map_err(|error| {
                            format!(
                                "Chain stopped at step {} ({}): {error}",
                                index + 1,
                                task.agent
                            )
                        })?;
                }
                Ok(previous)
            }
            Mode::Parallel => {
                let mut runs = Vec::with_capacity(tasks.len());
                for task in &tasks {
                    runs.push(self.run_one(&agents, task, &task.task, cancellation.clone()));
                }
                let results: Vec<_> = stream::iter(runs).buffered(MAX_CONCURRENCY).collect().await;
                let succeeded = results.iter().filter(|result| result.is_ok()).count();
                let sections: Vec<_> = tasks
                    .iter()
                    .zip(results)
                    .map(|(task, result)| match result {
                        Ok(output) => format!("### [{}] completed\n\n{output}", task.agent),
                        Err(error) => format!("### [{}] failed\n\n{error}", task.agent),
                    })
                    .collect();
                Ok(format!(
                    "Parallel: {succeeded}/{} succeeded\n\n{}",
                    tasks.len(),
                    sections.join("\n\n---\n\n")
                ))
            }
        }
    }

    async fn outcome(
        &self,
        arguments: Value,
        context: ToolContext,
        host: Option<&Arc<dyn ToolHost>>,
    ) -> Outcome {
        let arguments = match serde_json::from_value(arguments) {
            Ok(arguments) => arguments,
            Err(error) => return Outcome::Failed(format!("Invalid parameters: {error}")),
        };
        match self.run(arguments, &context, host).await {
            Ok(output) => Outcome::Succeeded(output),
            Err(error) => Outcome::Failed(error),
        }
    }
}

#[async_trait]
impl Tool for SubagentTool {
    fn spec(&self) -> ToolSpec {
        let task = json!({
            "type": "object",
            "properties": {
                "agent": {"type": "string", "description": "Name of the agent to invoke"},
                "task": {"type": "string", "description": "Task to delegate. In a chain, {previous} is the prior output"},
                "cwd": {"type": "string", "description": "Working directory for the agent process"}
            },
            "required": ["agent", "task"]
        });
        ToolSpec {
            name: "subagent".into(),
            description: format!(
                "Delegate tasks to specialized subagents with isolated context. Modes: single \
                 (agent + task), parallel (tasks array), chain (sequential with {{previous}} \
                 placeholder). The default agent scope is \"user\"; use \"both\" to include \
                 project agents in .pi/agents. User agents: {}",
                available(&self.discover(Scope::User))
            ),
            parameters: json!({
                "type": "object",
                "properties": {
                    "agent": {"type": "string", "description": "Name of the agent to invoke (for single mode)"},
                    "task": {"type": "string", "description": "Task to delegate (for single mode)"},
                    "tasks": {"type": "array", "description": "Array of {agent, task} for parallel execution", "items": task},
                    "chain": {"type": "array", "description": "Array of {agent, task} for sequential execution", "items": task},
                    "agentScope": {"type": "string", "enum": ["user", "project", "both"], "description": "Which agent directories to use. Default: user"},
                    "cwd": {"type": "string", "description": "Working directory for the agent process (single mode)"}
                }
            }),
        }
    }

    /// An agent can work for longer than a tool's default deadline.
    fn use_default_timeout(&self) -> bool {
        false
    }

    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        self.outcome(arguments, context, None).await
    }

    async fn invoke_with_host(
        &self,
        arguments: Value,
        context: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        self.outcome(arguments, context, Some(&host)).await
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::testing::{Host as Dialogs, context};
    use std::os::unix::fs::PermissionsExt;

    /// A stand-in for `pi` that answers with its last argument, and fails when
    /// asked to.
    fn fixture(trusted: bool) -> (tempfile::TempDir, SubagentTool) {
        let root = tempfile::tempdir().unwrap();
        let program = root.path().join("pi");
        std::fs::write(
            &program,
            "#!/bin/sh\nfor last; do :; done\ncase $last in *boom*) echo broke >&2; exit 3;; esac\necho \"$last\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        for (directory, name) in [("home/agents", "scout"), ("work/.pi/agents", "local")] {
            let directory = root.path().join(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(
                directory.join(format!("{name}.md")),
                format!("---\nname: {name}\ndescription: {name} agent\ntools: read, ls\n---\nBe brief.\n"),
            )
            .unwrap();
        }
        let host = Host {
            program,
            workspace: root.path().join("work"),
            agent_dir: root.path().join("home"),
            provider: "p".into(),
            model: "m".into(),
            endpoint: Some("http://example".into()),
            trusted,
            tools: None,
            arguments: vec!["--coding-tools".into()],
        };
        let tool = SubagentTool {
            model: Mutex::new((host.provider.clone(), host.model.clone())),
            host,
        };
        (root, tool)
    }

    async fn run(tool: &SubagentTool, arguments: Value) -> Outcome {
        tool.invoke(arguments, context()).await
    }

    #[tokio::test]
    async fn a_chain_passes_each_answer_to_the_next_step() {
        let (_root, tool) = fixture(false);
        let outcome = run(
            &tool,
            json!({"chain": [{"agent": "scout", "task": "one"}, {"agent": "scout", "task": "then {previous}"}]}),
        )
        .await;
        assert!(
            matches!(&outcome, Outcome::Succeeded(out) if out == "Task: then Task: one"),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn parallel_results_keep_their_order_and_failures() {
        let (_root, tool) = fixture(false);
        let outcome = run(
            &tool,
            json!({"tasks": [{"agent": "scout", "task": "boom"}, {"agent": "scout", "task": "ok"}]}),
        )
        .await;
        let Outcome::Succeeded(out) = outcome else {
            panic!("{outcome:?}")
        };
        assert!(out.starts_with("Parallel: 1/2 succeeded"));
        assert!(out.contains("### [scout] failed\n\nexit code 3: broke"));
        assert!(out.ends_with("### [scout] completed\n\nTask: ok"));
    }

    #[tokio::test]
    async fn untrusted_project_agents_need_a_yes() {
        let arguments = json!({"agent": "local", "task": "go", "agentScope": "project"});
        let (_root, tool) = fixture(false);
        let outcome = run(&tool, arguments.clone()).await;
        assert!(matches!(&outcome, Outcome::Succeeded(out) if out.starts_with("Canceled")));

        for (answer, ran) in [(false, false), (true, true)] {
            let dialogs: Arc<dyn ToolHost> =
                Arc::new(Dialogs::answering(UiResponse::Confirmed(answer)));
            let outcome = tool
                .invoke_with_host(arguments.clone(), context(), None, dialogs)
                .await;
            assert!(matches!(&outcome, Outcome::Succeeded(out) if (out == "Task: go") == ran));
        }

        let (_root, trusted) = fixture(true);
        let outcome = run(&trusted, arguments).await;
        assert!(matches!(&outcome, Outcome::Succeeded(out) if out == "Task: go"));
    }

    #[tokio::test]
    async fn one_mode_and_a_known_agent_are_required() {
        let (_root, tool) = fixture(false);
        for arguments in [json!({}), json!({"agent": "local", "task": "go"})] {
            let outcome = run(&tool, arguments).await;
            assert!(
                matches!(&outcome, Outcome::Failed(out) if out.contains("scout (user)")),
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn the_child_gets_the_session_model_limits_and_no_reentry() {
        let (root, tool) = fixture(true);
        let agents = tool.discover(Scope::User);
        let inside = tool.child_arguments(&agents[0], "go", &root.path().join("work"), None);
        let joined = inside.join(" ");
        assert!(joined.starts_with(
            "--print --no-session --provider p --model m --endpoint http://example --trust"
        ));
        assert!(joined.contains("--coding-tools"));
        assert!(joined.contains("--disable-extension subagent"));
        assert!(joined.contains("--disable-extension inline-bash"));
        assert!(joined.ends_with("--tools read,ls Task: go"));
        let outside = tool.child_arguments(&agents[0], "go", root.path(), None);
        assert!(outside.contains(&"--no-trust".to_owned()));

        *tool.model.lock().unwrap() = ("other".into(), "n".into());
        let switched = tool
            .child_arguments(&agents[0], "go", root.path(), None)
            .join(" ");
        assert!(switched.contains("--provider other --model n --no-trust"));
    }

    #[tokio::test]
    async fn a_dropped_call_still_interrupts_the_child() {
        let (root, tool) = fixture(false);
        let marker = root.path().join("interrupted");
        std::fs::write(
            &tool.host.program,
            format!(
                "#!/bin/sh\ntrap 'echo yes > {}; exit 130' INT\nsleep 30 >/dev/null 2>&1 &\nwait\n",
                marker.display()
            ),
        )
        .unwrap();
        let call = run(&tool, json!({"agent": "scout", "task": "wait"}));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), call)
                .await
                .is_err()
        );
        for _ in 0..100 {
            if marker.exists() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the child was not interrupted");
    }

    #[test]
    fn bundled_agent_definitions_parse() {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("agents");
        let mut agents = Vec::new();
        load_agents(&directory, false, &mut agents);
        let names: Vec<_> = agents.iter().map(|agent| agent.name.as_str()).collect();
        assert_eq!(names, ["planner", "reviewer", "scout", "worker"]);
    }
}
