fn run_fixture(scenario: &str) {
    let interpreter = if cfg!(windows) { "python" } else { "python3" };
    let output = std::process::Command::new(interpreter)
        // The CLI emits UTF-8 over pipes even when Windows uses another code page.
        .args(["-X", "utf8"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mcp_background_discovery.py"
        ))
        .arg(env!("CARGO_BIN_EXE_pi"))
        .arg(scenario)
        .output()
        .expect("start MCP discovery fixture");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn mcp_stdio_startup_waits_at_model_and_discovery_tool_boundaries() {
    run_fixture("discovery");
}

#[test]
fn codemode_calculation_and_unscoped_api_finish_while_mcp_connects() {
    run_fixture("codemode-unscoped");
}

#[test]
fn codemode_api_waits_only_for_the_named_mcp_server() {
    run_fixture("codemode-named-api");
}

#[test]
fn codemode_tool_alias_waits_only_for_its_mcp_server() {
    run_fixture("codemode-named-call");
}

#[test]
fn codemode_unscoped_discovery_sees_arrived_tools_while_another_server_connects() {
    run_fixture("codemode-arrived");
}

#[test]
fn codemode_can_call_a_tool_discovered_by_an_earlier_script_in_the_same_turn() {
    run_fixture("codemode-next-script");
}

#[test]
fn codemode_keeps_embedded_server_names_intact_after_late_discovery() {
    run_fixture("codemode-embedded-server");
}

#[test]
fn codemode_late_discovery_selects_shortened_tools_by_logical_name() {
    run_fixture("codemode-short-name-selected");
}

#[test]
fn codemode_late_discovery_excludes_shortened_tools_by_logical_namespace() {
    run_fixture("codemode-short-name-excluded");
}

#[test]
fn codemode_late_discovery_rejects_ambiguous_logical_names_across_servers() {
    run_fixture("codemode-late-name-collision");
    run_fixture("codemode-late-name-collision-v2-first");
}

#[test]
fn codemode_late_discovery_withdraws_already_registered_mcp_tools() {
    run_fixture("codemode-late-name-collision-registered");
    run_fixture("codemode-late-name-collision-registered-v2-first");
}

#[test]
fn codemode_pending_calls_update_aliases_after_a_name_collision() {
    run_fixture("codemode-late-name-collision-by-call");
    run_fixture("codemode-late-name-collision-registered-by-call");
}

#[test]
fn codemode_withdrawal_prevents_a_later_model_call_in_the_same_reply() {
    run_fixture("codemode-withdraws-model-call");
}

#[test]
fn codemode_withdrawal_omits_advice_for_a_later_undeclared_model_call() {
    run_fixture("codemode-withdraws-model-advice");
}

#[cfg(unix)]
#[test]
fn codemode_withdrawal_skips_authorization_for_a_later_model_call() {
    run_fixture("codemode-withdraws-model-authorization");
}

#[test]
fn codemode_registration_alias_keeps_its_owner_after_publication() {
    run_fixture("codemode-registration-alias");
}

#[test]
fn codemode_nested_registration_alias_keeps_its_owner_after_publication() {
    run_fixture("codemode-nested-registration-alias");
}

#[test]
fn mcp_direct_startup_deadline_allows_calculation_before_late_publication() {
    run_fixture("foreground-deadline");
}

#[test]
fn mcp_direct_wait_starts_with_the_first_prompt() {
    run_fixture("delayed-first-prompt");
}

#[cfg(unix)]
#[test]
fn mcp_handled_extension_input_preserves_first_prompt_wait() {
    run_fixture("handled-extension");
}

#[cfg(unix)]
#[test]
fn mcp_handled_worker_prompt_preserves_first_prompt_wait() {
    run_fixture("handled-worker");
}

#[cfg(unix)]
#[test]
fn mcp_handled_rpc_prompt_preserves_first_prompt_wait() {
    run_fixture("handled-rpc");
}

#[cfg(unix)]
#[test]
fn mcp_cli_input_hook_runs_before_first_prompt_wait() {
    run_fixture("handled-cli");
}

#[cfg(unix)]
#[test]
fn mcp_rpc_thinking_change_is_committed_during_input_hook() {
    run_fixture("live-thinking-prompt");
}

#[cfg(unix)]
#[test]
fn mcp_rpc_thinking_change_is_committed_during_extension_input_hook() {
    run_fixture("live-thinking-extension");
}

#[cfg(unix)]
#[test]
fn mcp_terminal_live_model_switch_keeps_discovered_tools_and_shell_context() {
    run_fixture("terminal-live-model");
}

#[test]
fn mcp_disabling_pending_startup_withdraws_prompt_and_codemode() {
    run_fixture("disable");
}

#[test]
fn mcp_manager_refreshes_open_server_list_and_detail() {
    run_fixture("manager-list");
    run_fixture("manager-detail");
}

#[test]
fn mcp_shutdown_cancels_stalled_initialization_before_startup_timeout() {
    run_fixture("shutdown");
}

#[cfg(target_os = "linux")]
#[test]
fn mcp_shutdown_kills_a_stdio_helper_after_its_leader_exits_on_eof() {
    run_fixture("connected-stdio-shutdown");
}

#[test]
fn mcp_dispatch_deadline_preserves_other_advertised_tool_calls() {
    run_fixture("dispatch-deadline");
}

#[test]
fn mcp_published_tool_call_completes_during_a_stalled_catalog_recheck() {
    run_fixture("stalled-recheck-call");
    run_fixture("stalled-recheck-print");
}

#[test]
fn mcp_post_call_recheck_preserves_the_final_answer_in_print_and_serve() {
    run_fixture("post-call-recheck-print");
    run_fixture("post-call-recheck-serve");
}

#[test]
fn mcp_reconnect_waits_for_the_previous_http_session_to_close() {
    run_fixture("stalled-recheck-reconnect");
}

#[test]
fn mcp_reenable_waits_for_the_http_session_stalled_in_tool_discovery_to_close() {
    run_fixture("enable-while-closing-discovery");
}

#[test]
fn mcp_reconnect_waits_for_http_session_cleanup_after_tool_discovery_fails() {
    run_fixture("reconnect-after-discovery-failure");
}

#[test]
fn mcp_reenable_waits_for_http_session_cleanup_after_tool_discovery_fails() {
    run_fixture("enable-while-closing-after-discovery-failure");
}

#[test]
fn mcp_sign_out_closes_the_session_before_removing_credentials() {
    run_fixture("stalled-recheck-sign-out");
}

#[test]
fn mcp_sign_out_with_a_credential_store_error_leaves_the_server_disconnected() {
    run_fixture("stalled-recheck-sign-out-failure");
}

#[test]
fn mcp_sign_out_uses_the_last_sent_token_without_refreshing() {
    run_fixture("stalled-recheck-sign-out-expiring");
}

#[test]
fn mcp_sign_out_preserves_a_login_saved_during_session_cleanup() {
    run_fixture("stalled-recheck-sign-out-concurrent-login");
}

#[test]
fn mcp_invalid_tool_search_does_not_wait_for_pending_discovery() {
    run_fixture("invalid-search");
}

#[test]
fn mcp_blank_tool_search_does_not_wait_for_pending_discovery() {
    run_fixture("blank-search");
}

#[test]
fn mcp_startup_auth_notice_is_safe_and_emitted_once_after_discovery() {
    run_fixture("startup-auth-notice");
}

#[test]
fn mcp_reconnect_waits_for_cancelled_first_prompt_oauth_probe() {
    run_fixture("cancelled-oauth-probe");
}

#[test]
fn mcp_tool_search_runs_between_preceding_and_following_tools() {
    run_fixture("ordered-search");
}

#[test]
fn mcp_manager_can_disable_direct_server_during_initialization() {
    run_fixture("manager-direct");
}

#[test]
fn mcp_manager_keeps_submenus_open_during_other_discovery() {
    run_fixture("manager-tools");
    run_fixture("manager-exposure");
}

#[test]
fn mcp_manager_shows_failure_details_without_transport_secrets() {
    run_fixture("manager-failure");
}

#[test]
fn mcp_failed_reconnect_replaces_diagnostic_and_preserves_discovery_tool() {
    run_fixture("manager-reconnect-failure");
}

#[test]
fn mcp_reconnect_applies_exposure_saved_while_connecting() {
    run_fixture("manager-reconnect-exposure");
}

#[test]
fn mcp_reconnect_discards_changed_transport_after_exposure_edit() {
    run_fixture("manager-reconnect-stale-transport");
}

#[test]
fn mcp_manager_stays_usable_while_enabling_a_server_and_applies_exposure_edits() {
    run_fixture("manager-enable-exposure");
}

#[test]
fn mcp_manager_discards_an_enable_attempt_after_a_transport_edit() {
    run_fixture("manager-enable-stale-transport");
}

#[test]
fn mcp_manager_can_disable_a_server_while_enabling_it() {
    run_fixture("manager-enable-disable");
}

#[cfg(unix)]
#[test]
fn mcp_manager_waits_for_stdio_exit_before_reenabling() {
    run_fixture("manager-enable-after-stdio-close");
}

#[cfg(unix)]
#[test]
fn mcp_configuration_failure_closes_pending_http_startup() {
    run_fixture("configuration-failure-cleanup");
}

#[cfg(unix)]
#[test]
fn mcp_resource_reload_failure_closes_pending_http_startup() {
    run_fixture("resource-reload-failure-cleanup");
}
