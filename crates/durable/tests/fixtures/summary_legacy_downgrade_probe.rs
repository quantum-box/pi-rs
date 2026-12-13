// Copy this fixture to crates/durable/tests/summary_legacy_downgrade_probe.rs
// in an isolated fed4c31aaac1550adc8d31fdbc7e3096e201c1a1 checkout. Build with
// `cargo +1.89 test -p pi-rs-durable --test summary_legacy_downgrade_probe --no-run`.
// Set PI_SUMMARY_OLD_SCHEDULER_TEST_BIN to that test executable when running
// terminal_summary_records_preserve_identity_without_exhausting_capacity.
use futures_util::{StreamExt, stream};
use pi_rs_core::{Model, ModelEvent, ModelRequest, ModelStream};
use pi_rs_durable::recovery::UncertainPolicy;
use pi_rs_durable::runtime::{Options, Scheduler, SummaryProviderIdentity};
use std::sync::Arc;
struct ModelStub;
#[async_trait::async_trait]
impl Model for ModelStub {
    async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        Ok(stream::iter(vec![Ok(ModelEvent::Complete {
            calls: vec![],
            usage: None,
        })])
        .boxed())
    }
}
#[tokio::test]
async fn old_scheduler_rejects_129_summary_records() {
    let db = std::env::var_os("PI_SUMMARY_DOWNGRADE_DB").unwrap();
    let options = Options {
        model: Arc::new(ModelStub),
        tools: vec![],
        restart_limit: 3,
        max_turns: 3,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    };
    let provider = SummaryProviderIdentity {
        model: "limit-model-v1".into(),
        settlement: "limit-ledger-v1".into(),
    };
    let result =
        Scheduler::open_with_summary_recovery(db, options, Default::default(), None, provider);
    match result {
        Err(err) => assert!(
            err.to_string().contains("summary discovery") && err.to_string().contains("limit"),
            "{err}"
        ),
        Ok(_) => panic!("legacy scheduler unexpectedly accepted 129 summary records"),
    }
}
