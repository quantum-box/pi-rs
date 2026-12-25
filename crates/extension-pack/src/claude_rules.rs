//! Port of Pi's `claude-rules.ts`: list `.claude/rules/` in the system prompt.
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use pi_rs_core::{
    BeforeAgentStartEvent, BeforeAgentStartResult, Extension, ExtensionResult, ExtensionState,
};

pub struct ClaudeRules {
    rules: PathBuf,
}

impl ClaudeRules {
    pub fn new(workspace: &Path) -> Self {
        Self {
            rules: workspace.join(".claude").join("rules"),
        }
    }
}

/// Markdown files below `directory`, relative to it. Symlinked directories are
/// not followed, so a link cycle cannot hang the scan.
fn markdown_files(directory: &Path, prefix: &str, found: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let name = format!("{prefix}{}", entry.file_name().to_string_lossy());
        if kind.is_dir() {
            markdown_files(&entry.path(), &format!("{name}/"), found);
        } else if kind.is_file() && name.ends_with(".md") {
            found.push(name);
        }
    }
}

fn section(files: &[String]) -> String {
    let list: Vec<_> = files
        .iter()
        .map(|file| format!("- .claude/rules/{file}"))
        .collect();
    format!(
        "\n\n## Project Rules\n\nThe following project rules are available in .claude/rules/:\n\n{}\n\n\
         When working on tasks related to these rules, use the read tool to load the relevant rule files for guidance.\n",
        list.join("\n")
    )
}

#[async_trait]
impl Extension for ClaudeRules {
    fn id(&self) -> &str {
        "claude-rules"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn handles_before_agent_start(&self) -> bool {
        true
    }

    async fn before_agent_start(
        &self,
        event: &BeforeAgentStartEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<BeforeAgentStartResult> {
        let mut files = Vec::new();
        markdown_files(&self.rules, "", &mut files);
        files.sort();
        Ok(BeforeAgentStartResult {
            message: None,
            system_prompt: (!files.is_empty())
                .then(|| format!("{}{}", event.system_prompt, section(&files))),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs_core::AgentStartTrigger;

    async fn prompt(workspace: &Path) -> Option<String> {
        ClaudeRules::new(workspace)
            .before_agent_start(
                &BeforeAgentStartEvent {
                    trigger: AgentStartTrigger::User {
                        prompt: "go".into(),
                        images: Vec::new(),
                    },
                    system_prompt: "base".into(),
                },
                None,
            )
            .await
            .unwrap()
            .system_prompt
    }

    #[tokio::test]
    async fn rule_files_are_listed_after_the_prompt() {
        let workspace = tempfile::tempdir().unwrap();
        assert_eq!(prompt(workspace.path()).await, None);
        let rules = workspace.path().join(".claude/rules");
        std::fs::create_dir_all(rules.join("web")).unwrap();
        std::fs::write(rules.join("web/api.md"), "x").unwrap();
        std::fs::write(rules.join("testing.md"), "x").unwrap();
        std::fs::write(rules.join("notes.txt"), "x").unwrap();
        let prompt = prompt(workspace.path()).await.unwrap();
        assert!(prompt.starts_with("base\n\n## Project Rules"));
        assert!(prompt.contains("- .claude/rules/testing.md\n- .claude/rules/web/api.md\n"));
        assert!(!prompt.contains("notes.txt"));
    }
}
