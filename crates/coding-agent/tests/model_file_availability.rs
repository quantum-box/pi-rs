use std::fs;
use std::path::Path;

use pi_rs::{Error, HostAuthBuilder, HostCredential, HostCredentialKind};
use pi_rs_coding_agent::auth_factory::{AuthFileReadGrants, AuthRoute};
use pi_rs_coding_agent::model_factory::{
    MissingModelCredential, ModelClientFactory, NativeModelApi,
};
use pi_rs_coding_agent::model_file::{ModelFileBindingError, ModelFileReadGrants, ModelFileRoute};
use serde_json::{Value, json};

fn chat_route(name: &str) -> ModelFileRoute {
    ModelFileRoute {
        provider: "relay".into(),
        api: NativeModelApi::OpenAiChat,
        base_url: format!("https://models.example.test/{name}"),
        endpoint: format!("https://runtime.example.test/{name}/v1/chat/completions"),
    }
}

fn write_models(path: &Path, provider: &str, declaration: Value) {
    fs::write(
        path,
        json!({"providers": { (provider): declaration }}).to_string(),
    )
    .unwrap();
}

fn missing(model: &str) -> MissingModelCredential {
    MissingModelCredential {
        provider: "relay".into(),
        model: model.into(),
    }
}

#[test]
fn file_availability_preserves_selection_and_rebinding_after_key_lookup() {
    let fixture = tempfile::tempdir().unwrap();
    let saved = chat_route("saved");
    let configured = chat_route("file");
    let unbound = chat_route("unbound");
    let grants = ModelFileReadGrants {
        file: fixture.path().join("models.json"),
        routes: vec![saved.clone(), configured.clone(), unbound.clone()],
    };
    write_models(
        &grants.file,
        "relay",
        json!({
            "api": "openai-completions",
            "baseUrl": saved.base_url,
            "apiKey": "fixture-$FIRST-$SECOND",
            "models": [
                {"id": "saved"},
                {"id": "file", "baseUrl": configured.base_url, "name": "Discarded", "contextWindow": 4096},
                {"id": "same-file-route", "baseUrl": configured.base_url},
                {
                    "id": "file",
                    "baseUrl": configured.base_url,
                    "name": "Selected",
                    "contextWindow": 8192,
                    "reasoning": true,
                    "thinkingLevelMap": {"medium": null},
                },
                {"id": "z-unavailable", "baseUrl": unbound.base_url},
                {"id": "a-unavailable", "baseUrl": unbound.base_url},
                {"id": "ungranted", "baseUrl": "https://outside.example.test/v1"},
            ],
            "modelOverrides": {"file": {
                "name": "Override",
                "thinkingLevelMap": {"medium": "high"},
            }},
        }),
    );
    let saved_auth = AuthFileReadGrants {
        file: fixture.path().join("auth.json"),
        routes: grants
            .routes
            .iter()
            .map(|route| AuthRoute {
                provider: route.provider.clone(),
                endpoint: route.endpoint.clone(),
            })
            .collect(),
    };
    fs::write(
        &saved_auth.file,
        json!({"relay": {"type": "api_key", "key": "synthetic-host-key", "endpoint": saved.endpoint}}).to_string(),
    )
    .unwrap();
    let factory = ModelClientFactory::new(saved_auth.load().unwrap());
    let key_routes = [saved, configured.clone()];
    let mut lookups = Vec::new();
    let available = grants
        .snapshot_availability_with_api_keys(&factory, &key_routes, |route, name| {
            lookups.push((route.clone(), name.to_owned()));
            Some("synthetic".into())
        })
        .unwrap();

    assert_eq!(
        available.ready.catalog().identities().collect::<Vec<_>>(),
        [
            ("relay", "file"),
            ("relay", "same-file-route"),
            ("relay", "saved")
        ]
    );
    assert_eq!(
        available.missing_credentials,
        [missing("z-unavailable"), missing("a-unavailable")]
    );
    let info = available.ready.catalog().info("relay", "file").unwrap();
    assert_eq!(info.display_name.as_deref(), Some("Override"));
    assert_eq!(info.context_window, Some(8192));
    assert!(
        available
            .ready
            .bind_thinking("relay", "file", "medium")
            .is_ok()
    );
    assert!(matches!(
        available
            .ready
            .bind_thinking("relay", "a-unavailable", "off"),
        Err(ModelFileBindingError::UnknownModel)
    ));
    assert_eq!(
        lookups,
        [
            (configured.clone(), "FIRST".into()),
            (configured, "SECOND".into())
        ]
    );

    assert!(matches!(
        grants.load_with_api_keys(&factory, &key_routes, |_, _| Some("synthetic".into())),
        Err(Error::Config(message)) if message == "model credential is not registered"
    ));
    assert!(matches!(
        grants.snapshot_with_api_keys(&factory, &key_routes, |_, _| Some("synthetic".into())),
        Err(Error::Config(message)) if message == "model credential is not registered"
    ));
}

#[test]
fn file_availability_memoizes_unresolved_opted_in_keys() {
    let fixture = tempfile::tempdir().unwrap();
    let route = chat_route("missing");
    let grants = ModelFileReadGrants {
        file: fixture.path().join("models.json"),
        routes: vec![route.clone()],
    };
    write_models(
        &grants.file,
        "relay",
        json!({"api": "openai-completions", "baseUrl": route.base_url,
               "apiKey": "$UNSET", "models": [{"id":"first"},{"id":"second"}]}),
    );
    let mut calls = 0;
    let available = grants
        .snapshot_availability_with_api_keys(
            &ModelClientFactory::default(),
            std::slice::from_ref(&route),
            |actual, name| {
                assert_eq!(actual, &route);
                assert_eq!(name, "UNSET");
                calls += 1;
                None
            },
        )
        .unwrap();

    assert_eq!(calls, 1);
    assert_eq!(available.ready.catalog().models().len(), 0);
    assert_eq!(
        available.missing_credentials,
        [missing("first"), missing("second")]
    );
}

#[test]
fn file_availability_validates_selected_models_before_filtering_missing_routes() {
    let fixture = tempfile::tempdir().unwrap();
    let route = chat_route("missing");
    let other = chat_route("other");
    let grants = ModelFileReadGrants {
        file: fixture.path().join("models.json"),
        routes: vec![route.clone(), other.clone()],
    };
    for (models, overrides, expected) in [
        (
            json!([{"id": " \t"}]),
            json!({}),
            "provider or model name is empty",
        ),
        (
            json!([{"id": "duplicate"}, {"id": "duplicate", "baseUrl": other.base_url}]),
            json!({}),
            "duplicate model identity across routes for provider relay",
        ),
        (
            json!([{"id": "one"}]),
            json!({"one": {"contextWindow": 0}}),
            "invalid models file declaration for granted provider relay",
        ),
    ] {
        write_models(
            &grants.file,
            "relay",
            json!({"api": "openai-completions", "baseUrl": route.base_url,
                   "apiKey": "$KEY", "models": models, "modelOverrides": overrides}),
        );
        assert!(matches!(
            grants.snapshot_availability_with_api_keys(
                &ModelClientFactory::default(),
                std::slice::from_ref(&route),
                |_, _| panic!("invalid declarations should fail before key lookup"),
            ),
            Err(Error::Config(message)) if message == expected
        ));
    }
}

#[test]
fn file_availability_propagates_invalid_file_keys_and_bound_client_errors() {
    let fixture = tempfile::tempdir().unwrap();
    let mut route = chat_route("invalid");
    route.api = NativeModelApi::OpenAiResponses;
    route.endpoint = "https://runtime.example.test/v1/responses".into();
    let grants = ModelFileReadGrants {
        file: fixture.path().join("models.json"),
        routes: vec![route.clone()],
    };
    let write = |key| {
        write_models(
            &grants.file,
            "relay",
            json!({"api": "openai-responses", "baseUrl": route.base_url,
                   "apiKey": key, "models": [{"id": "one"}]}),
        );
    };
    for (key, expected) in [
        (json!(42), "configured model API key must be a string"),
        (
            json!("malformed fixture key"),
            "invalid configured model API key",
        ),
    ] {
        write(key);
        assert!(matches!(
            grants.snapshot_availability_with_api_keys(
                &ModelClientFactory::default(), std::slice::from_ref(&route), |_, _| None,
            ),
            Err(Error::Config(message)) if message == expected
        ));
    }

    write(json!("$KEY"));
    let mut auth = HostAuthBuilder::new();
    auth.register(
        "relay",
        &route.endpoint,
        HostCredential::new(HostCredentialKind::Bearer, "synthetic-wrong-kind").unwrap(),
    )
    .unwrap();
    let factory = ModelClientFactory::new(auth.build());
    assert!(matches!(
        grants.snapshot_availability_with_api_keys(
            &factory, std::slice::from_ref(&route),
            |_, _| panic!("an exact bound credential takes precedence over the file key"),
        ),
        Err(Error::Config(message)) if message == "credential kind is not supported for this model API"
    ));
}

#[test]
fn strict_file_loaders_keep_adapter_validation_for_unbound_routes() {
    let fixture = tempfile::tempdir().unwrap();
    let route = ModelFileRoute {
        provider: "amazon-bedrock".into(),
        api: NativeModelApi::BedrockConverse,
        base_url: "https://declared.example.test/v1".into(),
        endpoint: "https://custom-runtime.example.test".into(),
    };
    let grants = ModelFileReadGrants {
        file: fixture.path().join("models.json"),
        routes: vec![route.clone()],
    };
    write_models(
        &grants.file,
        &route.provider,
        json!({"api": "bedrock-converse-stream", "baseUrl": route.base_url,
               "models": [{"id": "example"}]}),
    );

    let factory = ModelClientFactory::default();
    let expected = "custom Bedrock endpoints require an explicit region";
    assert!(matches!(grants.load(&factory), Err(Error::Config(message)) if message == expected));
    assert!(
        matches!(grants.snapshot(&factory), Err(Error::Config(message)) if message == expected)
    );
    let available = grants
        .snapshot_availability_with_api_keys(&factory, &[], |_, _| None)
        .unwrap();
    let mut auth = HostAuthBuilder::new();
    auth.register(
        &route.provider,
        &route.endpoint,
        HostCredential::new(HostCredentialKind::ApiKey, "synthetic-bound-key").unwrap(),
    )
    .unwrap();
    assert!(matches!(
        grants.snapshot_availability_with_api_keys(
            &ModelClientFactory::new(auth.build()),
            &[],
            |_, _| None,
        ),
        Err(Error::Config(message)) if message == expected
    ));
    assert_eq!(available.ready.catalog().models().len(), 0);
    assert_eq!(
        available.missing_credentials,
        [MissingModelCredential {
            provider: route.provider,
            model: "example".into()
        }]
    );
}
