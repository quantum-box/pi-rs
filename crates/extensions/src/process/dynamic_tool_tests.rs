use super::*;
use pi_rs_core::{
    Model, ModelEvent, ModelStream, OperationState, Registry, SessionBuilder, ToolCall,
};
use std::os::unix::fs::PermissionsExt;

const ECHO_EXECUTABLE: &str = r#"#!/usr/bin/env python3
import json
import sys

startup = not sys.argv[0].endswith('-command-only')

def register(name):
    desc = {
        'spec': {
            'name': name,
            'description': 'Dynamic executable echo',
            'parameters': {'type': 'object', 'required': ['text'],
                           'properties': {'text': {'type': 'string'}}},
        },
        'execution': 'sequential',
    }
    print(json.dumps({'type': 'register_tool', 'tool': desc}), flush=True)
    return json.loads(sys.stdin.readline())

if '--pi-rs-extension-v2' in sys.argv:
    envelope = json.loads(sys.stdin.readline())
    request = envelope['request']
    assert envelope['has_tool_registration']
    if request['type'] == 'lifecycle':
        assert request['event']['type'] == 'session_start'
        assert register('echo_session') == {'Ok': None}
        assert envelope['has_usage_records']
        usage = {'kind':'classifier', 'provider':'fixture', 'model':'startup',
                 'usage':{'input':1,'output':0,'cacheRead':0,'cacheWrite':0,'totalTokens':1,
                          'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}}
        print(json.dumps({'type':'append_usage', 'record':usage}), flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok': None}
        value = None
    else:
        assert request['type'] == 'command_with_tool_registration_v1'
        assert ('echo_session' in [tool['name'] for tool in envelope['tools']]) == startup
        reply = register(request['arguments'])
        if 'Err' in reply:
            assert 'invalid or duplicate tool name' in reply['Err']
            value = {'Err': {'Callback': reply['Err']}}
        else:
            value = {'Ok': {'state': None, 'actions': []}}
    print(json.dumps({'type': 'complete', 'response': {'Ok': value}}), flush=True)
else:
    request = json.load(sys.stdin)
    kind = request['type']
    if kind == 'describe':
        value = {
            'id': 'echo-executable', 'dependencies': [], 'commands': ['add-echo-tool'],
            'tools': [], 'lifecycle_hook': startup, 'session_lifecycle_hook': startup,
            'lifecycle_host_calls': True, 'dynamic_tool_registration_v1': startup,
            'dynamic_tool_commands_v1': True,
        }
    elif kind in ('context', 'before_request'):
        value = request['request']
    elif kind == 'invoke':
        assert request['name'] == 'echo_command'
        value = {'status': 'succeeded', 'detail': '[exec] ' + request['arguments']['text']}
    elif kind == 'before_tool':
        value = {'allow': True, 'reason': None}
    else:
        value = None
    print(json.dumps({'version': 1, 'response': {'Ok': value}}))
"#;

struct EchoModel;

#[async_trait::async_trait]
impl Model for EchoModel {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        let names: Vec<_> = request
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        assert_eq!(names, ["echo_command", "echo_session"]);
        let events = if request
            .messages
            .iter()
            .any(|message| matches!(message, Message::Tool { .. }))
        {
            vec![
                Ok(ModelEvent::Text("done".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ]
        } else {
            vec![Ok(ModelEvent::Complete {
                calls: vec![ToolCall {
                    id: "echo".into(),
                    name: "echo_command".into(),
                    arguments: r#"{"text":"round trip"}"#.into(),
                }],
                usage: None,
            })]
        };
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

fn fixture_executable(path: &Path) -> ExecutableExtension {
    std::fs::write(path, ECHO_EXECUTABLE).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    ExecutableExtension::load(path).unwrap()
}

#[tokio::test]
async fn executable_can_register_tools_at_startup_and_in_a_command() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dynamic-extension");
    let extension = fixture_executable(&path);
    assert!(extension.tools().is_empty());
    let mut registry = Registry::default();
    registry.register(Arc::new(extension)).unwrap();
    let mut session = SessionBuilder::new(Arc::new(EchoModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();

    assert!(session.tools().is_empty());
    session.start().await.unwrap();
    assert_eq!(session.active_tool_names(), ["echo_session"]);
    {
        let journal = session.journal().unwrap();
        let usage = journal
            .records()
            .iter()
            .filter_map(|entry| match &entry.event {
                pi_rs_core::Event::UsageRecorded { record } => Some(record),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].model, "startup");
        assert_eq!(usage[0].usage.input, 1);
    }
    let invalid = session
        .invoke_registered_command("add-echo-tool", "bad name")
        .await
        .unwrap_err();
    assert!(
        invalid
            .to_string()
            .contains("invalid or duplicate tool name"),
        "{invalid}"
    );
    session
        .extension_command("echo-executable", "add-echo-tool", "echo_command")
        .unwrap();
    assert_eq!(
        session
            .registered_tool("echo_command")
            .unwrap()
            .extension_source_path
            .as_deref(),
        Some(path.canonicalize().unwrap().as_path())
    );

    assert_eq!(session.prompt("echo this").await.unwrap(), "done");
    let operations = session.journal().unwrap().operations();
    assert_eq!(operations.len(), 1);
    assert!(
        matches!(&operations[0].1, OperationState::Finished(Outcome::Succeeded(output)) if output == "[exec] round trip")
    );
}

#[tokio::test]
async fn executable_can_negotiate_command_registration_without_startup_registration() {
    let dir = tempfile::tempdir().unwrap();
    let extension = fixture_executable(&dir.path().join("dynamic-command-only"));
    assert!(!extension.supports_tool_registration_on_start());
    assert!(extension.supports_dynamic_tool_commands());
    let mut registry = Registry::default();
    registry.register(Arc::new(extension)).unwrap();
    let mut session = SessionBuilder::new(Arc::new(EchoModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();

    session.start().await.unwrap();
    assert!(session.tools().is_empty());
    session
        .invoke_registered_command("add-echo-tool", "echo_command")
        .await
        .unwrap();
    assert_eq!(session.active_tool_names(), ["echo_command"]);
}
