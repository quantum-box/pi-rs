use pi_rs_core::{AttachmentRef, Outcome, ToolResultPatch, ToolResultPatchV2};
use serde_json::json;

#[test]
fn structured_result_patches_preserve_content_and_attachments() {
    let original = Outcome::Structured {
        data: json!({"content":[{"type":"text","text":"note"},{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}]}),
        attachments: vec![AttachmentRef {
            id: "asset".into(),
            media_type: "image/png".into(),
        }],
    };
    let updated = ToolResultPatch {
        output: None,
        details: Some(json!({"source":"hook"})),
    }
    .apply(&original)
    .unwrap();
    let Outcome::StructuredWithDetails {
        data,
        attachments,
        details,
    } = &updated
    else {
        panic!("expected structured details")
    };
    assert_eq!(data["content"][1]["data"], "aW1hZ2U=");
    assert_eq!(attachments.len(), 1);
    assert_eq!(details["source"], "hook");
    let errored = ToolResultPatchV2 {
        output: None,
        details: None,
        is_error: Some(true),
    }
    .apply(&updated)
    .unwrap();
    assert!(errored.is_error());
    let Outcome::StructuredWithDetails {
        data,
        attachments,
        details,
    } = &errored
    else {
        panic!("expected structured error")
    };
    assert_eq!(data["content"][1]["data"], "aW1hZ2U=");
    assert_eq!(attachments.len(), 1);
    assert_eq!(details["source"], "hook");
    let replaced = ToolResultPatchV2 {
        output: Some("note".into()),
        details: None,
        is_error: None,
    }
    .apply(&errored)
    .unwrap();
    assert!(
        matches!(replaced, Outcome::TextResult { output, details: Some(details), is_error: true } if output == "note" && details["source"] == "hook")
    );
    assert!(
        matches!(original, Outcome::Structured { ref data, .. } if data.get("isError").is_none())
    );
}

#[test]
fn scalar_structured_error_patch_does_not_discard_data() {
    let original = Outcome::Structured {
        data: json!([1, 2]),
        attachments: vec![],
    };
    assert!(
        ToolResultPatchV2 {
            output: None,
            details: None,
            is_error: Some(true)
        }
        .apply(&original)
        .is_err()
    );
    assert!(matches!(original, Outcome::Structured { ref data, .. } if data == &json!([1, 2])));
}

#[tokio::test]
async fn structured_to_text_replacement_cannot_claim_unchanged_content() {
    struct Hook;
    #[async_trait::async_trait]
    impl pi_rs_core::Extension for Hook {
        fn id(&self) -> &str {
            "type-changing-hook"
        }
        async fn tool_result_update_with_presence(
            &self,
            _: &pi_rs_core::ToolCall,
            outcome: &Outcome,
            _: &pi_rs_core::ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: Option<std::sync::Arc<dyn pi_rs_core::ToolHost>>,
        ) -> pi_rs_core::ExtensionResult<(Option<Outcome>, Option<bool>)> {
            Ok((Some(Outcome::Succeeded(outcome.tool_content())), Some(true)))
        }
    }
    let original = Outcome::Structured {
        data: json!({"content":[{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}]}),
        attachments: vec![],
    };
    let call = pi_rs_core::ToolCall {
        id: "id".into(),
        name: "read".into(),
        arguments: "{}".into(),
    };
    let context = pi_rs_core::ToolContext {
        operation_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        cancellation: pi_rs_core::CancellationToken::new(),
    };
    let (_, unchanged) =
        pi_rs_core::track_tool_result_presence(&Hook, &call, &original, &context, None, None)
            .await
            .unwrap();
    assert_eq!(unchanged, Some(false));
}

#[tokio::test]
async fn mcp_projection_survives_current_and_older_details_hooks() {
    struct Hook(bool);

    #[async_trait::async_trait]
    impl pi_rs_core::Extension for Hook {
        fn id(&self) -> &str {
            "mcp-details-hook"
        }

        async fn tool_result_update_with_presence(
            &self,
            _: &pi_rs_core::ToolCall,
            outcome: &Outcome,
            _: &pi_rs_core::ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: Option<std::sync::Arc<dyn pi_rs_core::ToolHost>>,
        ) -> pi_rs_core::ExtensionResult<(Option<Outcome>, Option<bool>)> {
            let details = json!(["hook", null]);
            let updated = if self.0 {
                let Outcome::StructuredWithDetails {
                    data, attachments, ..
                } = outcome
                else {
                    panic!("expected structured outcome");
                };
                Outcome::StructuredWithDetails {
                    data: data.clone(),
                    attachments: attachments.clone(),
                    details,
                }
            } else {
                ToolResultPatchV2 {
                    details: Some(details),
                    ..Default::default()
                }
                .apply(outcome)?
            };
            Ok((Some(updated), Some(true)))
        }
    }

    let source = json!(["fixture", "lookup"]);
    let original = Outcome::StructuredWithDetails {
        data: json!({
            "content":[{"type":"resource_link","uri":"mock://notes","name":"Notes"}],
            "piRsLinkSource":source,
        }),
        attachments: vec![],
        details: json!({"piRsMcpProjection":"piRsLinkSource"}),
    };
    let call = pi_rs_core::ToolCall {
        id: "id".into(),
        name: "mcp__fixture__lookup".into(),
        arguments: "{}".into(),
    };
    let context = pi_rs_core::ToolContext {
        operation_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        cancellation: pi_rs_core::CancellationToken::new(),
    };

    for older_sdk in [true, false] {
        let (updated, unchanged) = pi_rs_core::track_tool_result_presence(
            &Hook(older_sdk),
            &call,
            &original,
            &context,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(unchanged, Some(true));
        let updated = updated.unwrap();
        assert_eq!(updated.mcp_projection_field(), Some("piRsLinkSource"));
        let Outcome::StructuredWithDetails { data, details, .. } = updated else {
            panic!("expected structured outcome");
        };
        assert_eq!(details, json!(["hook", null]));
        assert_eq!(
            Outcome::mcp_projection_origin(&data["piRsLinkSource"]),
            &source
        );
        assert_eq!(data["content"][0]["uri"], "mock://notes");
    }
}

#[tokio::test]
async fn mcp_projection_tracks_the_link_across_structured_hook_edits() {
    struct ReplaceResult(Outcome);

    #[async_trait::async_trait]
    impl pi_rs_core::Extension for ReplaceResult {
        fn id(&self) -> &str {
            "mcp-structured-result-hook"
        }

        async fn tool_result_update_with_presence(
            &self,
            _: &pi_rs_core::ToolCall,
            _: &Outcome,
            _: &pi_rs_core::ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            _: Option<std::sync::Arc<dyn pi_rs_core::ToolHost>>,
        ) -> pi_rs_core::ExtensionResult<(Option<Outcome>, Option<bool>)> {
            Ok((Some(self.0.clone()), Some(true)))
        }
    }

    let origin = json!(["fixture", "lookup"]);
    let data = json!({
        "content": [
            {"type":"text","text":"original"},
            {"type":"resource_link","uri":"mock://notes","name":"Notes"}
        ],
        "structuredContent":{"text":"original"},
        "piRsLinkSource":origin,
        "piRsResourceReader":"application field",
    });
    let marked = Outcome::StructuredWithDetails {
        data: data.clone(),
        attachments: vec![],
        details: json!({"piRsMcpProjection":"piRsLinkSource","note":"keep"}),
    };
    let wrapped = ToolResultPatchV2 {
        details: Some(json!({"note":"keep"})),
        ..Default::default()
    }
    .apply(&marked)
    .unwrap();
    let unmarked = Outcome::StructuredWithDetails {
        data,
        attachments: vec![],
        details: json!({"note":"keep"}),
    };
    let call = pi_rs_core::ToolCall {
        id: "id".into(),
        name: "mcp__fixture__lookup".into(),
        arguments: "{}".into(),
    };
    let context = pi_rs_core::ToolContext {
        operation_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        cancellation: pi_rs_core::CancellationToken::new(),
    };

    for (original, has_origin) in [(&marked, true), (&wrapped, true), (&unmarked, false)] {
        let Outcome::StructuredWithDetails {
            data,
            details: original_details,
            ..
        } = original
        else {
            unreachable!();
        };
        for (uri, replaces_origin) in [
            ("mock://notes", false),
            ("mock://different", false),
            ("mock://notes", true),
        ] {
            let replacement_origin = json!({"piRsMcpProjectionOrigin":true});
            let mut edited = data.clone();
            edited["content"][0]["text"] = json!("redacted");
            edited["content"][1]["uri"] = json!(uri);
            edited["structuredContent"]["text"] = json!("redacted");
            if replaces_origin {
                edited["piRsLinkSource"] = replacement_origin.clone();
            }

            for replacement_details in [
                Some(original_details.clone()),
                Some(json!(["hook"])),
                Some(json!({"piRsMcpProjection":"piRsResourceReader"})),
                Some(json!({"piRsMcpProjection":"piRsLinkSource","note":"replacement"})),
                None,
            ] {
                let replacement = match &replacement_details {
                    Some(details) => Outcome::StructuredWithDetails {
                        data: edited.clone(),
                        attachments: vec![],
                        details: details.clone(),
                    },
                    None => Outcome::Structured {
                        data: edited.clone(),
                        attachments: vec![],
                    },
                };
                let (updated, unchanged) = pi_rs_core::track_tool_result_presence(
                    &ReplaceResult(replacement),
                    &call,
                    original,
                    &context,
                    None,
                    None,
                )
                .await
                .unwrap();
                assert_eq!(unchanged, Some(false));

                let updated = updated.unwrap();
                let retained = has_origin && uri == "mock://notes" && !replaces_origin;
                assert_eq!(
                    updated.mcp_projection_field(),
                    retained.then_some("piRsLinkSource")
                );
                let (data, details) = match updated {
                    Outcome::StructuredWithDetails { data, details, .. } => (data, Some(details)),
                    Outcome::Structured { data, .. } => (data, None),
                    other => panic!("expected structured outcome, got {other:?}"),
                };
                assert_eq!(data["content"][0]["text"], "redacted");
                assert_eq!(data["content"][1]["uri"], uri);
                assert_eq!(data["structuredContent"]["text"], "redacted");
                assert_eq!(data["piRsResourceReader"], "application field");

                if retained {
                    assert_eq!(
                        Outcome::mcp_projection_origin(&data["piRsLinkSource"]),
                        &origin
                    );
                    assert_eq!(details, replacement_details);
                } else {
                    if replaces_origin {
                        assert_eq!(data["piRsLinkSource"], replacement_origin);
                    } else if has_origin {
                        assert!(data.get("piRsLinkSource").is_none());
                    } else {
                        assert_eq!(data["piRsLinkSource"], origin);
                    }
                    let expected_details = match replacement_details {
                        Some(value)
                            if &value == original_details
                                && value["piRsMcpProjection"] == "piRsLinkSource" =>
                        {
                            Some(json!({"note":"keep"}))
                        }
                        value => value,
                    };
                    assert_eq!(details, expected_details);
                }
            }
        }
    }
}
