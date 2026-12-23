//! Experimental primitives for a durable agent runtime.
//!
//! State transitions must be committed atomically by the host. This crate is
//! under development; it does not yet provide a complete agent harness.

#[cfg(feature = "anthropic-messages")]
pub mod anthropic_messages;
pub mod application_entry;
#[allow(dead_code)] // Storage protocol only; it cannot authorize dispatch.
mod async_task_protocol;
pub mod async_task_tool;
mod chord_ops;
mod code_mode_dispatch;
pub mod code_mode_journal;
#[cfg(feature = "coding-tools")]
pub mod coding_tools;
pub mod compact;
pub mod content;
pub mod conversation;
pub mod conversation_signal;
pub mod document;
#[allow(dead_code)] // Internal identity binding, not a dispatch API.
mod executor_handoff;
pub mod extension;
pub mod foreground_subagent;
pub mod fork;
pub mod images;
pub mod input_entry;
#[allow(dead_code)] // Storage foundation; not wired into tool execution yet.
mod keyed_child;
pub mod keyed_tool;
pub mod model;
pub mod nested;
mod nested_fence;
pub mod nested_identity;
#[allow(dead_code)] // Storage protocol only; no scheduler or executor handoff.
mod nested_suspension;
pub mod observer;
#[cfg(feature = "openai-responses")]
pub mod openai_responses;
pub mod output;
pub mod owned_subagent;
pub mod ownership_edge;
pub mod poll;
pub mod progress;
mod progress_retention;
mod published_progress_retention;
pub mod recovery;
pub mod report;
pub mod reset;
#[allow(dead_code)] // Private manifest format; no writer or fork authorization yet.
mod reset_manifest;
pub mod retry_policy;
pub mod runtime;
pub mod session_membership;
pub mod session_transaction;
pub mod state;
pub mod streamed_output;
pub mod subagent;
pub mod subagent_management;
#[allow(dead_code)] // Private operation storage, not a public admission API.
mod summary_store;
#[allow(dead_code)] // Private worker until placement and admission are integrated.
mod summary_worker;
pub mod task;
pub mod task_driver;
pub mod task_scheduler;
pub mod task_store;
pub mod task_tool;
pub mod tool;
pub mod tool_progress;
pub mod tool_projection;
pub mod tool_search;
pub mod transcript;
pub mod wake_delivery;
pub mod worker_activity;

#[cfg(test)]
extern crate self as pi_rs_durable;
#[cfg(test)]
mod conversation_claim_boundary_tests;

/// Publish the complete payload before another process can observe the marker.
#[cfg(test)]
pub(crate) fn publish_ready_marker(path: std::path::PathBuf, data: impl AsRef<[u8]>) {
    let staging = path.with_extension("tmp");
    std::fs::write(&staging, data).unwrap();
    std::fs::rename(staging, path).unwrap();
}
