use super::*;
use std::os::unix::fs::PermissionsExt;

struct Host {
    supported: bool,
    input: std::sync::Mutex<Option<pi_rs_core::ExtensionUserMessage>>,
    usage: std::sync::Mutex<Vec<pi_rs_core::UsageRecord>>,
}

#[async_trait::async_trait]
impl ToolHost for Host {
    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn call(&self, _: &str, _: Value) -> Outcome {
        unreachable!("this fixture does not call tools")
    }

    fn supports_usage_records(&self) -> bool {
        true
    }

    async fn append_usage(&self, record: pi_rs_core::UsageRecord) -> ExtensionResult<()> {
        self.usage.lock().unwrap().push(record);
        Ok(())
    }

    fn supports_user_messages(&self) -> bool {
        self.supported
    }

    async fn send_user_message(
        &self,
        message: pi_rs_core::ExtensionUserMessage,
    ) -> ExtensionResult<()> {
        assert!(
            self.supported,
            "the protocol must enforce the advertised capability"
        );
        *self.input.lock().unwrap() = Some(message);
        Ok(())
    }
}

#[tokio::test]
async fn executable_user_input_negotiates_and_acknowledges_duplex_delivery() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("extension.py");
    std::fs::write(
        &path,
        r#"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    assert request['type'] == 'describe'
    result = {'id':'fixture','dependencies':[],'commands':[],'host_calls':True,
        'tools':[{'spec':{'name':'send','description':'fixture','parameters':{'type':'object'}},
                  'execution':'sequential','transactional':True}]}
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    request = json.loads(sys.stdin.readline())
    assert request['has_usage_records']
    usage = {'kind':'classifier','provider':'fixture','model':'input-check',
             'usage':{'input':2,'output':0,'cacheRead':0,'cacheWrite':0,'totalTokens':2,
                      'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}}
    print(json.dumps({'type':'append_usage','record':usage}), flush=True)
    assert json.loads(sys.stdin.readline()) == {'Ok':None}
    print(json.dumps({'type':'send_user_message',
        'message':{'content':'from executable','deliverAs':'followUp'}}), flush=True)
    response = json.loads(sys.stdin.readline())
    if request.get('has_user_messages'):
        assert response == {'Ok':None}, response
    else:
        assert 'has_user_messages' not in request
        assert response == {'Err':'user message delivery is unavailable'}, response
    print(json.dumps({'type':'complete','response':{
        'Ok':{'outcome':{'status':'succeeded','detail':'done'}}}}), flush=True)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    let extension = ExecutableExtension::load(path).unwrap();
    let tool = extension.tools().pop().unwrap();
    for supported in [true, false] {
        let host = Arc::new(Host {
            supported,
            input: Default::default(),
            usage: Default::default(),
        });
        let context = ToolContext {
            operation_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            cancellation: CancellationToken::new(),
        };
        let outcome = tool
            .invoke_transaction(serde_json::json!({}), context, None, host.clone())
            .await
            .outcome;
        assert_eq!(outcome, Outcome::Succeeded("done".into()));
        let usage = host.usage.lock().unwrap();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].usage.input, 2);
        let sent = host.input.lock().unwrap().take();
        if supported {
            let input = sent.unwrap().into_input(true).unwrap();
            assert_eq!(input.text, "from executable");
            assert_eq!(
                input.streaming_behavior,
                Some(pi_rs_core::InputKind::FollowUp)
            );
        } else {
            assert!(sent.is_none());
        }
    }
}

#[tokio::test]
async fn tree_and_compaction_hooks_receive_compatible_usage_records() {
    let usage: pi_rs_core::UsageRecord = serde_json::from_value(serde_json::json!({
        "kind":"classifier", "provider":"fixture", "model":"input-check",
        "usage":{"input":2,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":2,
                 "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
    }))
    .unwrap();
    let record = pi_rs_core::Record {
        version: 1,
        id: 3,
        parent: Some(2),
        run_id: None,
        timestamp: Some("2026-12-14T00:00:00Z".into()),
        event: pi_rs_core::Event::UsageRecorded { record: usage },
    };
    let tree = TreePreparation {
        target_id: 2,
        old_leaf_id: 3,
        common_ancestor_id: Some(2),
        entries_to_summarize: vec![record.clone()],
        user_wants_summary: true,
        custom_instructions: None,
        replace_instructions: false,
        label: None,
    };
    let compaction = pi_rs_core::CompactionPreparation {
        branch_entries: vec![record],
        first_kept_entry: Some(3),
        tokens_before: 1,
        reason: pi_rs_core::CompactionTrigger::Manual,
        will_retry: false,
        custom_instructions: None,
    };
    let script = r#"#!/usr/bin/env python3
import json, os, sys
_, profile, transport = os.path.basename(sys.argv[0]).split('-')
modern = profile == 'modern'
duplex = '--pi-rs-extension-v2' in sys.argv
request = json.loads(sys.stdin.readline())['request'] if duplex else json.load(sys.stdin)
kind = request['type']
if kind == 'describe':
    result = {'id':'projection','dependencies':[],'tools':[],'commands':[],
              'tree_navigation_hook':True,'before_summary_compaction_v1':True}
    if modern:
        result.update(usage_records_v1=True, pi_lifecycle_fields=True)
    if transport == 'duplex':
        result.update(tree_hook_host_calls=True, compaction_hook_host_calls=True)
else:
    assert duplex == (transport == 'duplex')
    prep = request['preparation']
    if kind == 'before_tree':
        records = prep['entriesToSummarize' if modern or duplex else 'entries_to_summarize']
    else:
        assert kind == 'before_summary_compaction'
        records = prep['branchEntries']
    record, = records
    assert record['id'] == 3 and record['parent'] == 2
    assert record['timestamp'] == '2026-12-14T00:00:00Z'
    event = record['event']
    if modern:
        assert event['type'] == 'usage_recorded' and event['record']['usage']['input'] == 2
    else:
        assert event == {'type':'source_entry','format':'pi-rs:usage-record','entry':None}
    result = {'cancel':True}
response = {'Ok':result}
frame = {'type':'complete','response':response} if duplex else {'version':1,'response':response}
print(json.dumps(frame), flush=True)
"#;
    let root = tempfile::tempdir().unwrap();
    for profile in ["legacy", "modern"] {
        for transport in ["oneshot", "duplex"] {
            let path = root.path().join(format!("extension-{profile}-{transport}"));
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            let extension = ExecutableExtension::load(path).unwrap();
            let cancel = CancellationToken::new();
            let veto = extension
                .before_tree_with_host(&tree, None, &cancel, Arc::new(DetachedHost))
                .await
                .unwrap()
                .unwrap();
            assert!(veto.cancel, "{profile} {transport} tree");
            let veto = extension
                .before_summary_compaction(&compaction, None, Arc::new(DetachedHost))
                .await
                .unwrap()
                .unwrap();
            assert!(veto.cancel, "{profile} {transport} compaction");
        }
    }
}
