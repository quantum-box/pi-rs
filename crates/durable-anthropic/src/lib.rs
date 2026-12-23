//! Opt-in Anthropic Messages adapter for pi-rs durable.
//!
//! The implementation lives in `pi-rs-durable` behind its `anthropic-messages`
//! feature, so the `pi-rs-durable` executable can use it too.
pub use pi_rs_durable::anthropic_messages::AnthropicAdapter;
