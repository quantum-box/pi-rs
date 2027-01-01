use std::fs;

use pi_rs_coding_agent::prompt_resources::{PromptReadGrants, PromptResourceFactory};

#[test]
fn grants_precedence_and_snapshot_reload_are_explicit() {
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let global = temp.path().join("global");
    fs::create_dir_all(project.join(".pi")).unwrap();
    fs::create_dir_all(&global).unwrap();
    fs::write(global.join("SYSTEM.md"), "global").unwrap();
    fs::write(global.join("APPEND_SYSTEM.md"), "global append").unwrap();
    fs::write(project.join(".pi/SYSTEM.md"), "\u{feff}project").unwrap();
    let factory = PromptResourceFactory::default();
    assert_eq!(
        factory
            .load(&PromptReadGrants::default())
            .unwrap()
            .compose("default"),
        "default"
    );
    let grants = PromptReadGrants {
        project: Some(project.clone()),
        global: Some(global.clone()),
    };
    let first = factory.load(&grants).unwrap();
    assert_eq!(first.compose("default"), "project\n\nglobal append");
    assert_eq!(
        first.system.as_ref().unwrap().source.as_deref(),
        Some(project.join(".pi/SYSTEM.md").as_path())
    );
    fs::remove_file(project.join(".pi/SYSTEM.md")).unwrap();
    fs::write(project.join(".pi/APPEND_SYSTEM.md"), "project append").unwrap();
    let next = factory.load(&grants).unwrap();
    assert_eq!(next.compose("default"), "global\n\nproject append");
    assert_eq!(first.compose("default"), "project\n\nglobal append");
    let revoked = factory
        .load(&PromptReadGrants {
            project: None,
            global: Some(global),
        })
        .unwrap();
    assert_eq!(revoked.compose("default"), "global\n\nglobal append");
}

#[test]
fn explicit_values_override_discovery_and_empty_append_disables_it() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("SYSTEM.md"), "disk").unwrap();
    fs::write(temp.path().join("APPEND_SYSTEM.md"), "disk append").unwrap();
    let grants = PromptReadGrants {
        global: Some(temp.path().to_owned()),
        project: None,
    };
    let factory = PromptResourceFactory {
        system: Some("literal".into()),
        append: Some(vec![]),
    };
    let snapshot = factory.load(&grants).unwrap();
    assert_eq!(snapshot.compose("default"), "literal");
    assert_eq!(snapshot.system.unwrap().source, None);
    let factory = PromptResourceFactory {
        system: None,
        append: Some(vec!["a".into(), "b".into()]),
    };
    assert_eq!(
        factory.load(&grants).unwrap().compose("default"),
        "disk\n\na\n\nb"
    );
}

#[test]
fn failed_reload_does_not_replace_existing_snapshot_or_fall_back() {
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let global = temp.path().join("global");
    fs::create_dir_all(project.join(".pi")).unwrap();
    fs::create_dir_all(&global).unwrap();
    fs::write(global.join("SYSTEM.md"), "safe").unwrap();
    let grants = PromptReadGrants {
        project: Some(project.clone()),
        global: Some(global),
    };
    let factory = PromptResourceFactory::default();
    let snapshot = factory.load(&grants).unwrap();
    fs::write(project.join(".pi/SYSTEM.md"), [0xff]).unwrap();
    assert!(factory.load(&grants).is_err());
    assert_eq!(snapshot.compose("default"), "safe");
    fs::write(project.join(".pi/SYSTEM.md"), vec![b'x'; 256 * 1024 + 1]).unwrap();
    assert!(factory.load(&grants).is_err());
}

#[derive(Default)]
struct Capture(std::sync::Mutex<Vec<pi_rs::ModelRequest>>);

#[async_trait::async_trait]
impl pi_rs::Model for Capture {
    async fn stream(&self, request: pi_rs::ModelRequest) -> pi_rs::Result<pi_rs::ModelStream> {
        self.0.lock().unwrap().push(request);
        Ok(Box::pin(futures_util::stream::iter(vec![
            Ok(pi_rs::ModelEvent::Text("done".into())),
            Ok(pi_rs::ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])))
    }
}

#[tokio::test]
async fn applied_snapshot_reaches_model_and_reload_is_host_controlled() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("SYSTEM.md");
    fs::write(&path, "first").unwrap();
    let grants = PromptReadGrants {
        global: Some(temp.path().to_owned()),
        project: None,
    };
    let factory = PromptResourceFactory::default();
    let snapshot = factory.load(&grants).unwrap();
    let model = std::sync::Arc::new(Capture::default());
    let mut session = snapshot
        .apply(
            pi_rs::SessionBuilder::new(model.clone(), "fixture"),
            "default",
        )
        .in_memory()
        .unwrap();
    fs::write(path, "second").unwrap();
    let next = factory.load(&grants).unwrap();
    session.prompt("hello").await.unwrap();
    assert!(
        model.0.lock().unwrap()[0]
            .messages
            .iter()
            .any(|m| matches!(m, pi_rs::Message::System { content } if content == "first"))
    );
    session.set_system_prompt(next.compose("default")).unwrap();
    session.prompt("again").await.unwrap();
    assert!(
        model.0.lock().unwrap()[1]
            .messages
            .iter()
            .any(|m| matches!(m, pi_rs::Message::System { content } if content == "second"))
    );
    session.close().await.unwrap();
}

#[test]
fn empty_system_uses_default_without_falling_back_to_global() {
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let global = temp.path().join("global");
    fs::create_dir_all(project.join(".pi")).unwrap();
    fs::create_dir_all(&global).unwrap();
    fs::write(project.join(".pi/SYSTEM.md"), "").unwrap();
    fs::write(global.join("SYSTEM.md"), "global").unwrap();
    let grants = PromptReadGrants {
        project: Some(project),
        global: Some(global),
    };
    let snapshot = PromptResourceFactory::default().load(&grants).unwrap();
    assert_eq!(snapshot.system.as_ref().unwrap().text, "");
    assert_eq!(snapshot.compose("default"), "default");
    let explicit = PromptResourceFactory {
        system: Some(String::new()),
        append: Some(vec!["append".into()]),
    };
    assert_eq!(
        explicit.load(&grants).unwrap().compose("default"),
        "default\n\nappend"
    );
}

#[cfg(unix)]
#[test]
fn fifo_prompt_is_rejected_without_blocking() {
    use std::os::unix::ffi::OsStrExt;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    const CHILD: &str = "PI_RS_PROMPT_FIFO_TEST_CHILD";
    if let Some(directory) = std::env::var_os(CHILD) {
        let grants = PromptReadGrants {
            global: Some(directory.into()),
            project: None,
        };
        let error = PromptResourceFactory::default().load(&grants).unwrap_err();
        assert!(error.to_string().contains("not a regular file"));
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("SYSTEM.md");
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "fifo_prompt_is_rejected_without_blocking"])
        .env(CHILD, temp.path())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "FIFO check subprocess failed: {status}");
            break;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("opening FIFO blocked");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn context_snapshots_use_granted_order_and_pi_filename_precedence() {
    use pi_rs_coding_agent::prompt_resources::ContextReadGrants;
    let root = tempfile::tempdir().unwrap();
    let global = root.path().join("global");
    let project = root.path().join("project");
    std::fs::create_dir_all(&global).unwrap();
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir(global.join("AGENTS.override.md")).unwrap();
    std::fs::write(global.join("CLAUDE.md"), "global").unwrap();
    std::fs::write(project.join("AGENTS.md"), "normal").unwrap();
    std::fs::write(project.join("AGENTS.override.md"), "\u{feff}override").unwrap();
    let grants = ContextReadGrants {
        directories: vec![global.clone(), project.clone(), global.clone()],
    };
    let snapshot = grants.load().unwrap();
    assert_eq!(
        snapshot
            .files
            .iter()
            .map(|file| file.text.as_str())
            .collect::<Vec<_>>(),
        ["global", "override"]
    );
    assert!(snapshot.render().contains(&format!(
        "<project_instructions path=\"{}\">\noverride\n</project_instructions>",
        project.join("AGENTS.override.md").display()
    )));
    std::fs::remove_file(project.join("AGENTS.override.md")).unwrap();
    assert_eq!(grants.load().unwrap().files[1].text, "normal");
    assert_eq!(snapshot.files[1].text, "override");
    assert!(
        ContextReadGrants::default()
            .load()
            .unwrap()
            .render()
            .is_empty()
    );
}

#[test]
fn context_read_failure_does_not_return_partial_snapshot() {
    use pi_rs_coding_agent::prompt_resources::ContextReadGrants;
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("AGENTS.md"), [0xff]).unwrap();
    assert!(
        ContextReadGrants {
            directories: vec![root.path().to_owned()]
        }
        .load()
        .is_err()
    );
}

#[test]
fn nested_worktree_context_shadows_matching_main_filename_only() {
    use pi_rs_coding_agent::prompt_resources::ContextReadGrants;
    let temp = tempfile::tempdir().unwrap();
    let main = temp.path().join("main");
    let nested = main.join("worktrees/feature");
    let other = main.join("worktrees");
    let sibling = temp.path().join("sibling");
    for dir in [&main, &nested, &other, &sibling] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::fs::write(main.join("AGENTS.md"), "main").unwrap();
    std::fs::write(nested.join("AGENTS.md"), "worktree").unwrap();
    std::fs::write(other.join("AGENTS.md"), "ancestor").unwrap();
    std::fs::write(sibling.join("AGENTS.md"), "sibling").unwrap();
    let grants = ContextReadGrants {
        directories: vec![main.clone(), other.clone(), nested.clone(), sibling.clone()],
    };
    let snapshot = grants
        .load_with_nested_worktree(&main, &nested, None)
        .unwrap();
    assert_eq!(
        snapshot
            .files
            .iter()
            .map(|f| f.text.as_str())
            .collect::<Vec<_>>(),
        ["ancestor", "worktree", "sibling"]
    );
    assert_eq!(
        grants
            .load_with_nested_worktree(&main, &sibling, None)
            .unwrap()
            .files
            .len(),
        4
    );
    assert!(
        grants
            .load_with_nested_worktree(&main, temp.path(), None)
            .is_err()
    );
    std::fs::remove_file(nested.join("AGENTS.md")).unwrap();
    std::fs::write(nested.join("CLAUDE.md"), "different").unwrap();
    assert_eq!(
        grants
            .load_with_nested_worktree(&main, &nested, None)
            .unwrap()
            .files
            .len(),
        4
    );
}

#[cfg(unix)]
#[test]
fn worktree_context_symlink_shadows_main_by_directory_not_file_target() {
    use pi_rs_coding_agent::prompt_resources::ContextReadGrants;
    let temp = tempfile::tempdir().unwrap();
    let main = temp.path().join("main");
    let nested = main.join("worktrees/feature");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(main.join("AGENTS.md"), "instructions").unwrap();
    std::os::unix::fs::symlink(main.join("AGENTS.md"), nested.join("AGENTS.md")).unwrap();
    let grants = ContextReadGrants {
        directories: vec![main.clone(), nested.clone()],
    };
    let result = grants
        .load_with_nested_worktree(&main, &nested, None)
        .unwrap();
    assert_eq!(result.files.len(), 1);
    assert_eq!(result.files[0].path, nested.join("AGENTS.md"));
}

#[cfg(unix)]
#[test]
fn worktree_shadow_preserves_separately_granted_main_alias() {
    use pi_rs_coding_agent::prompt_resources::ContextReadGrants;
    let temp = tempfile::tempdir().unwrap();
    let main = temp.path().join("main");
    let alias = temp.path().join("global");
    let nested = main.join("worktrees/feature");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(main.join("AGENTS.md"), "global and main").unwrap();
    std::fs::write(nested.join("AGENTS.md"), "worktree").unwrap();
    std::os::unix::fs::symlink(&main, &alias).unwrap();
    for directories in [
        vec![alias.clone(), main.clone(), nested.clone()],
        vec![main.clone(), alias.clone(), nested.clone()],
    ] {
        let result = ContextReadGrants { directories }
            .load_with_nested_worktree(&main, &nested, None)
            .unwrap();
        assert_eq!(
            result.files.iter().map(|f| &f.path).collect::<Vec<_>>(),
            [&alias.join("AGENTS.md"), &nested.join("AGENTS.md")]
        );
    }
}

#[test]
fn worktree_shadow_preserves_global_role_with_identical_path() {
    use pi_rs_coding_agent::prompt_resources::ContextReadGrants;
    let temp = tempfile::tempdir().unwrap();
    let main = temp.path().join("main");
    let nested = main.join("worktree");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(main.join("AGENTS.md"), "global").unwrap();
    std::fs::write(nested.join("AGENTS.md"), "worktree").unwrap();
    let grants = ContextReadGrants {
        directories: vec![main.clone(), main.clone(), nested.clone()],
    };
    let result = grants
        .load_with_nested_worktree(&main, &nested, Some(&main))
        .unwrap();
    assert_eq!(
        result
            .files
            .iter()
            .map(|f| f.text.as_str())
            .collect::<Vec<_>>(),
        ["global", "worktree"]
    );
    assert!(
        grants
            .load_with_nested_worktree(&main, &nested, Some(temp.path()))
            .is_err()
    );
}

#[test]
fn explicit_prompt_files_require_grants_and_preserve_snapshots() {
    use pi_rs_coding_agent::prompt_resources::{
        ExplicitPromptResourceFactory, PromptInput, PromptReadGrants,
    };
    let root = tempfile::tempdir().unwrap();
    let system = root.path().join("system.md");
    let appendix = root.path().join("append.md");
    std::fs::write(&system, "\u{feff}system").unwrap();
    std::fs::write(&appendix, "appendix").unwrap();
    let factory = ExplicitPromptResourceFactory {
        system: Some(PromptInput::File(system.clone())),
        append: Some(vec![
            PromptInput::Literal("literal".into()),
            PromptInput::File(appendix.clone()),
        ]),
    };
    let grants = PromptReadGrants::default();
    assert!(
        factory
            .load(&grants, std::slice::from_ref(&system))
            .is_err()
    );
    let files = vec![system.clone(), appendix.clone()];
    let snapshot = factory.load(&grants, &files).unwrap();
    assert_eq!(snapshot.system.as_ref().unwrap().text, "system");
    assert_eq!(
        snapshot.system.as_ref().unwrap().source.as_ref(),
        Some(&system)
    );
    assert_eq!(
        snapshot
            .append
            .iter()
            .map(|p| p.text.as_str())
            .collect::<Vec<_>>(),
        ["literal", "appendix"]
    );
    assert_eq!(snapshot.append[1].source.as_ref(), Some(&appendix));
    std::fs::remove_file(&appendix).unwrap();
    assert!(factory.load(&grants, &files).is_err());
    assert_eq!(snapshot.append[1].text, "appendix");
    std::fs::write(&appendix, [0xff]).unwrap();
    assert!(factory.load(&grants, &files).is_err());
    std::fs::write(&appendix, vec![b'a'; 256 * 1024 + 1]).unwrap();
    assert!(factory.load(&grants, &files).is_err());
    let relative = ExplicitPromptResourceFactory {
        system: Some(PromptInput::File("relative.md".into())),
        append: None,
    };
    assert!(relative.load(&grants, &["relative.md".into()]).is_err());
    let traversal = root.path().join("../system.md");
    let invalid = ExplicitPromptResourceFactory {
        system: Some(PromptInput::File(traversal.clone())),
        append: None,
    };
    assert!(invalid.load(&grants, &[traversal]).is_err());
}

#[test]
fn explicit_prompt_inputs_enforce_aggregate_limits() {
    use pi_rs_coding_agent::prompt_resources::{
        ExplicitPromptResourceFactory, PromptInput, PromptReadGrants,
    };
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("large.md");
    std::fs::write(&path, vec![b'a'; 256 * 1024]).unwrap();
    let mut factory = ExplicitPromptResourceFactory {
        system: None,
        append: Some(vec![PromptInput::File(path.clone()); 16]),
    };
    let grants = PromptReadGrants::default();
    let files = [path.clone()];
    assert_eq!(factory.load(&grants, &files).unwrap().append.len(), 16);
    factory
        .append
        .as_mut()
        .unwrap()
        .push(PromptInput::File(path));
    assert!(factory.load(&grants, &files).is_err());
    factory.append = Some(vec![PromptInput::Literal("a".repeat(4 * 1024 * 1024 + 1))]);
    assert!(factory.load(&grants, &[]).is_err());
    factory.append = Some(vec![PromptInput::Literal(String::new()); 128]);
    assert_eq!(factory.load(&grants, &[]).unwrap().append.len(), 128);
    factory
        .append
        .as_mut()
        .unwrap()
        .push(PromptInput::Literal(String::new()));
    assert!(factory.load(&grants, &[]).is_err());
}

#[tokio::test]
async fn combined_resource_snapshot_reaches_the_model_in_pi_section_order() {
    use pi_rs_coding_agent::resource_factory::{ResourceFactory, ResourceReadGrants};
    use pi_rs_coding_agent::skill_resources::SkillReader;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir(root.join(".pi")).unwrap();
    fs::write(root.join(".pi/SYSTEM.md"), "custom preamble").unwrap();
    fs::write(root.join(".pi/APPEND_SYSTEM.md"), "extra guidance").unwrap();
    fs::write(root.join("AGENTS.md"), "repository context").unwrap();
    let skills = root.join("skills");
    for (name, visibility) in [
        ("visible", ""),
        ("manual", "disable-model-invocation: true\n"),
    ] {
        let directory = skills.join(name);
        fs::create_dir_all(&directory).unwrap();
        fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: A & B\n{visibility}---\nSkill instructions"),
        )
        .unwrap();
    }
    let templates = root.join("templates");
    fs::create_dir(&templates).unwrap();
    fs::write(templates.join("review.md"), "Review $1").unwrap();
    let theme = root.join("dark.json");
    fs::write(&theme, include_str!("../assets/themes/dark.json")).unwrap();
    let mut grants = ResourceReadGrants::default();
    grants.prompts.project = Some(root.to_owned());
    grants.context.directories = vec![root.to_owned()];
    grants.skill_directories = vec![skills];
    grants.template_directories = vec![templates];
    grants.themes.files = vec![theme.clone()];

    let factory = ResourceFactory::default();
    let snapshot = factory.load(&grants).unwrap();
    assert_eq!(snapshot.skills.skills.len(), 2);
    assert_eq!(snapshot.templates[0].name, "review");
    assert_eq!(snapshot.templates[0].body, "Review $1");
    assert_eq!(snapshot.themes.themes()[0].path(), theme);
    let without_reader = format!(
        "custom preamble\n\n<addendum>\nextra guidance\n</addendum>\n\n<project_context>\nProject-specific instructions and guidelines:\n\n<project_instructions path=\"{}\">\nrepository context\n</project_instructions>\n</project_context>\n\n<cwd>\n{}\n</cwd>",
        root.join("AGENTS.md").display(),
        root.to_string_lossy().replace('\\', "/"),
    );
    assert_eq!(
        snapshot.system_prompt("default", root, None).unwrap(),
        without_reader
    );
    let with_reader = snapshot
        .system_prompt("default", root, Some(SkillReader::Read))
        .unwrap();
    assert!(with_reader.contains("</project_context>\n\n<skills>\nThe following skills"));
    assert!(with_reader.contains("<description>A &amp; B</description>"));
    assert!(with_reader.contains("<name>visible</name>"));
    assert!(!with_reader.contains("<name>manual</name>"));
    assert!(with_reader.contains("</skills>\n\n<cwd>"));

    let model = std::sync::Arc::new(Capture::default());
    let mut session = snapshot
        .apply(
            pi_rs::SessionBuilder::new(model.clone(), "fixture"),
            "default",
            root,
            Some(SkillReader::Read),
        )
        .unwrap()
        .in_memory()
        .unwrap();
    fs::write(root.join(".pi/SYSTEM.md"), "new preamble").unwrap();
    assert!(
        factory
            .load(&grants)
            .unwrap()
            .system_prompt("default", root, None)
            .unwrap()
            .starts_with("new preamble")
    );
    fs::write(theme, "malformed").unwrap();
    assert!(factory.load(&grants).is_err());
    session.prompt("hello").await.unwrap();
    assert!(model.0.lock().unwrap()[0].messages.iter().any(
        |message| matches!(message, pi_rs::Message::System { content } if content == &with_reader)
    ));

    // Validate paths before the broken theme or any earlier resource can be read.
    grants
        .template_directories
        .push("relative-directory".into());
    let error = factory.load(&grants).unwrap_err().to_string();
    assert!(error.contains("resource grant must be absolute"));
}

#[tokio::test]
async fn reloading_package_resources_installs_the_snapshot_and_preserves_history() {
    use pi_rs_coding_agent::resource_factory::{ResourceFactory, ResourceReadGrants};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let system = root.join("SYSTEM.md");
    fs::write(&system, "before reload").unwrap();
    let mut grants = ResourceReadGrants::default();
    grants.prompts.global = Some(root.to_owned());
    let before_root = root.join("before");
    let after_root = root.join("after");
    for directory in [&before_root, &after_root] {
        fs::create_dir_all(directory.join("prompts")).unwrap();
        fs::create_dir_all(directory.join("themes")).unwrap();
    }
    fs::write(before_root.join("prompts/before.md"), "old template").unwrap();
    fs::write(after_root.join("prompts/after.md"), "new template").unwrap();
    fs::write(
        before_root.join("themes/dark.json"),
        include_str!("../assets/themes/dark.json"),
    )
    .unwrap();
    let after_theme = after_root.join("themes/light.json");
    fs::write(&after_theme, "malformed").unwrap();

    let factory = ResourceFactory::default();
    let mut active = factory
        .load_with_package_provenance(&grants, &[], std::slice::from_ref(&before_root))
        .unwrap();
    let model = std::sync::Arc::new(Capture::default());
    let mut session = active
        .0
        .resources
        .apply(
            pi_rs::SessionBuilder::new(model.clone(), "fixture"),
            "default",
            root,
            None,
        )
        .unwrap()
        .in_memory()
        .unwrap();
    let id = session.session_id().unwrap();
    session.prompt("first").await.unwrap();
    let history = session.messages().unwrap();

    fs::write(system, "after reload").unwrap();
    assert!(
        factory
            .load_with_package_provenance(&grants, &[], std::slice::from_ref(&after_root))
            .is_err()
    );
    assert!(
        session
            .configured_system_prompt()
            .starts_with("before reload")
    );
    assert_eq!(active.0.resources.templates[0].body, "old template");

    fs::write(&after_theme, include_str!("../assets/themes/light.json")).unwrap();
    let mut replacement = factory
        .load_with_package_provenance(&grants, &[], std::slice::from_ref(&after_root))
        .unwrap();
    let update = replacement
        .0
        .resources
        .reload_update(pi_rs::Registry::default(), "default", root, None)
        .unwrap();
    session
        .reload_with_host_state(&update, &mut active, &mut replacement)
        .await
        .unwrap();
    assert_eq!(session.session_id().unwrap(), id);
    assert_eq!(session.messages().unwrap(), history);
    assert_eq!(active.0.resources.templates[0].body, "new template");
    assert_eq!(active.0.resources.themes.themes()[0].path(), after_theme);
    assert_eq!(
        active.1.prompts[0].path,
        after_root.join("prompts/after.md")
    );
    assert_eq!(replacement.0.resources.templates[0].body, "old template");

    session.prompt("second").await.unwrap();
    let requests = model.0.lock().unwrap();
    for (request, prefix) in requests.iter().zip(["before reload", "after reload"]) {
        assert!(request.messages.iter().any(
            |message| matches!(message, pi_rs::Message::System { content } if content.starts_with(prefix))
        ));
    }
    assert_eq!(requests.len(), 2);
}

#[test]
fn combined_prompt_distinguishes_empty_append_literals_and_files() {
    use pi_rs_coding_agent::prompt_resources::{ExplicitPromptResourceFactory, PromptInput};
    use pi_rs_coding_agent::resource_factory::{ResourceFactory, ResourceReadGrants};

    let temp = tempfile::tempdir().unwrap();
    let empty = temp.path().join("empty.md");
    fs::write(&empty, "").unwrap();
    let factory = ResourceFactory {
        prompts: ExplicitPromptResourceFactory {
            system: None,
            append: Some(vec![
                PromptInput::Literal(String::new()),
                PromptInput::File(empty.clone()),
                PromptInput::Literal("guidance".into()),
            ]),
        },
    };
    let snapshot = factory
        .load(&ResourceReadGrants {
            prompt_files: vec![empty],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        snapshot
            .system_prompt("default", std::path::Path::new(""), None)
            .unwrap(),
        "default\n\n<addendum>\n\n\nguidance\n</addendum>\n\n<cwd>\n\n</cwd>"
    );
}
