//! Effective thinking controls shared by RPC and the terminal.
use pi_rs::{Error, Result};

use super::Cli;

pub(super) use super::model_thinking_levels::LEVELS;

pub(super) fn reported(args: &Cli) -> Option<&[String]> {
    args.thinking_profile
        .as_ref()
        .filter(|(model, levels, _)| model == &args.model && !levels.is_empty())
        .map(|(_, levels, _)| levels.as_slice())
}

pub(super) fn adopted_reasoning(args: &Cli) -> Option<bool> {
    if args.uses_llama_chat_router() {
        return Some(
            args.llama_chat_model()
                .is_some_and(|model| model.reasoning()),
        );
    }
    args.thinking_profile
        .as_ref()
        .filter(|(model, _, _)| model == &args.model)
        .and_then(|(_, _, reasoning)| *reasoning)
        .or_else(|| {
            args.selected_model_metadata().and_then(|model| model.reasoning)
        })
}

fn llama_levels(args: &Cli) -> Vec<String> {
    args.llama_chat_model()
        .map_or_else(|| vec!["off".into()], |model| model.thinking_levels())
}

pub(super) fn available(args: &mut Cli) -> Vec<String> {
    available_levels(args, true).expect("thinking discovery is enabled")
}

pub(super) fn available_without_discovery(args: &mut Cli) -> Option<Vec<String>> {
    available_levels(args, false)
}

fn available_levels(args: &mut Cli, discover: bool) -> Option<Vec<String>> {
    if args.uses_llama_chat_router() {
        if !discover {
            return None;
        }
        args.refresh_selected_llama_chat_catalog(
            super::operation_models::LlamaCachePolicy::ReadOnly,
        );
        return Some(llama_levels(args));
    }
    let adapter = args
        .model_profiles
        .model_adapter(&args.provider, &args.model);
    let metadata = args.selected_model_metadata();
    let required = adapter == super::providers::Adapter::Bedrock
        && pi_rs::bedrock::requires_thinking(
            &args.model,
            metadata.as_ref().and_then(|model| model.name.as_deref()),
        );
    let filter_levels = |mut levels: Vec<String>| {
        if required {
            levels.retain(|level| level != "off");
            if levels.is_empty() {
                levels.push("low".into());
            }
        }
        levels
    };
    if adapter == super::providers::Adapter::GoogleInteractions {
        let levels = metadata
            .as_ref()
            .and_then(|model| model.levels(adapter))
            .unwrap_or_else(|| {
                pi_rs::google::interactions_thinking_levels(&args.model)
                    .unwrap_or(&["off"])
                    .iter()
                    .map(|level| (*level).into())
                    .collect()
            });
        return Some(levels);
    }
    if let Some(levels) = reported(args) {
        return Some(filter_levels(levels.to_vec()));
    }
    let configured = metadata.as_ref().and_then(|model| model.levels(adapter));
    let discover_first = adapter == super::providers::Adapter::Anthropic
        && args.provider.id() == "anthropic"
        && args.allow_model_probes()
        && metadata.as_ref().is_some_and(|model| {
            model.reasoning == Some(true)
                && model.adaptive_thinking().is_none()
                && !model.has_thinking_level_map()
        });
    if let Some(levels) = configured.as_ref().filter(|_| !discover_first) {
        let levels = filter_levels(levels.clone());
        args.thinking_profile = Some((
            args.model.clone(),
            levels.clone(),
            metadata.as_ref().and_then(|model| model.reasoning),
        ));
        return Some(levels);
    }
    let fallback = || match adapter {
        super::providers::Adapter::ChatCompletions
        | super::providers::Adapter::MistralConversations
        | super::providers::Adapter::PiMessages => {
            LEVELS.iter().map(|level| (*level).into()).collect()
        }
        super::providers::Adapter::OpenAiResponses
        | super::providers::Adapter::AzureResponses
        | super::providers::Adapter::CodexResponses => pi_rs::openai::thinking_levels(&args.model),
        super::providers::Adapter::Anthropic
            if matches!(
                args.provider.id(),
                "fireworks" | "openrouter" | "vercel-ai-gateway"
            ) && args
                .model_profiles
                .model(&args.provider, &args.model)
                .is_some_and(|model| model.reasoning == Some(true)) =>
        {
            ["off", "low", "medium", "high"].map(str::to_owned).to_vec()
        }
        super::providers::Adapter::Anthropic => vec!["off".into()],
        super::providers::Adapter::Bedrock => {
            let metadata = args.model_profiles.model(&args.provider, &args.model);
            if metadata
                .as_ref()
                .is_some_and(|model| model.reasoning == Some(false))
            {
                vec!["off".into()]
            } else {
                pi_rs::bedrock::thinking_levels(
                    &args.model,
                    metadata.as_ref().and_then(|model| model.name.as_deref()),
                )
            }
        }
        super::providers::Adapter::GoogleInteractions => vec!["off".into()],
        super::providers::Adapter::Extension => metadata
            .as_ref()
            .and_then(|model| model.levels(super::providers::Adapter::Extension))
            .unwrap_or_else(|| vec!["off".into()]),
        super::providers::Adapter::Google | super::providers::Adapter::GoogleVertex => {
            pi_rs::google::model_thinking_levels(&args.model)
        }
    };
    // A capability can be known even when the server did not enumerate levels.
    // Reuse that discovery without treating fallback levels as server-reported.
    if args
        .thinking_profile
        .as_ref()
        .is_some_and(|(model, levels, reasoning)| {
            model == &args.model && levels.is_empty() && reasoning.is_some()
        })
    {
        return Some(filter_levels(configured.unwrap_or_else(fallback)));
    }
    if !args.allow_model_probes() {
        return Some(filter_levels(fallback()));
    }
    if !discover {
        return None;
    }
    let connection = args.clone();
    let discovered = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()?;
        runtime.block_on(async {
            let client = connection
                .connect_provider(&connection.provider, Some(&connection.model))
                .ok()?;
            client.thinking_levels(&connection.model).await
        })
    })
    .join()
    .ok()
    .flatten();
    if let Some((levels, reasoning)) = discovered {
        let known_levels = levels.map(filter_levels);
        let levels = known_levels
            .clone()
            .unwrap_or_else(|| filter_levels(configured.unwrap_or_else(&fallback)));
        args.thinking_profile = Some((
            args.model.clone(),
            known_levels.unwrap_or_default(),
            reasoning,
        ));
        Some(levels)
    } else {
        Some(filter_levels(configured.unwrap_or_else(fallback)))
    }
}

pub(super) fn clamp<'a>(requested: &str, levels: &'a [String]) -> &'a str {
    if let Some(level) = levels.iter().find(|level| *level == requested) {
        return level;
    }
    if let Some(index) = LEVELS.iter().position(|level| *level == requested) {
        for candidate in LEVELS[index..].iter().chain(LEVELS[..index].iter().rev()) {
            if let Some(level) = levels.iter().find(|level| level == candidate) {
                return level;
            }
        }
    }
    levels.first().map_or("off", String::as_str)
}

pub(super) fn ant_ling_default(args: &Cli) -> Option<String> {
    if args.provider.id() != "ant-ling" {
        return None;
    }
    let model = args.model_profiles.model(&args.provider, &args.model)?;
    let adapter = args
        .model_profiles
        .model_adapter(&args.provider, &args.model);
    // Pi uses medium when the setting is omitted, then clamps to the model's levels.
    Some(clamp("medium", &model.levels(adapter)?).into())
}

pub(super) fn adjust(args: &mut Cli) {
    if let Some(requested) = args.thinking.clone() {
        if args.uses_llama_chat_router() {
            if args.llama_chat_model().is_some() {
                args.thinking = Some(clamp(&requested, &llama_levels(args)).into());
            }
            return;
        }
        let levels = available(args);
        if reported(args).is_some()
            || args
                .model_profiles
                .model_adapter(&args.provider, &args.model)
                != super::providers::Adapter::ChatCompletions
        {
            args.thinking = Some(clamp(&requested, &levels).into());
        }
    }
}

pub(super) fn set(args: &mut Cli, requested: &str) -> Result<()> {
    let level = resolve(args, requested)?;
    persist(args, &level)
}

pub(super) fn resolve(args: &mut Cli, requested: &str) -> Result<String> {
    let levels = available(args);
    if let Some(level) = levels
        .iter()
        .find(|level| level.eq_ignore_ascii_case(requested))
    {
        return Ok(level.clone());
    }
    let requested = LEVELS
        .iter()
        .find(|level| level.eq_ignore_ascii_case(requested))
        .ok_or_else(|| Error::Config("invalid thinking level".into()))?;
    Ok(clamp(requested, &levels).into())
}

pub(super) fn cycle(args: &mut Cli) -> Result<Option<String>> {
    let next = next_level(args);
    if let Some(next) = next
        .as_ref()
        .filter(|next| args.thinking.as_ref() != Some(next))
    {
        persist(args, next)?;
    }
    Ok(next)
}

pub(super) fn next_level(args: &mut Cli) -> Option<String> {
    let levels = available(args);
    let reasoning = adopted_reasoning(args);
    if levels.is_empty() || (reasoning != Some(true) && levels.iter().all(|level| level == "off")) {
        return None;
    }
    let current = args.thinking.as_deref().unwrap_or("off");
    let index = levels
        .iter()
        .position(|level| level == current)
        .map_or(0, |index| (index + 1) % levels.len());
    Some(levels[index].clone())
}

fn persist(args: &mut Cli, level: &str) -> Result<()> {
    args.open_session()?
        .select_thinking_level(args.recorded_provider(), args.recorded_model(), level)?;
    select(args, level);
    Ok(())
}

pub(super) fn select(args: &mut Cli, level: &str) {
    let previous_level = args.thinking.as_deref().unwrap_or("off").to_owned();
    args.thinking = Some(level.into());
    if previous_level != level {
        args.selection_events
            .push(pi_rs::LifecycleEvent::ThinkingLevelSelect {
                level: level.into(),
                previous_level,
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs::Session;

    #[test]
    fn ant_ling_applies_the_clamped_default_before_restoring_a_session() {
        use clap::Parser;

        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.provider = args.model_profiles.provider("ant-ling").unwrap();
        args.model = "Ling-3.1-flash".into();
        args.apply_model_thinking_defaults();
        assert_eq!(args.thinking.as_deref(), Some("high"));

        args.thinking = Some("off".into());
        args.apply_model_thinking_defaults();
        assert_eq!(args.thinking.as_deref(), Some("off"));
    }

    #[test]
    fn capability_without_levels_preserves_fallback_and_is_not_reported_levels() {
        use clap::Parser;
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.model = "dynamic".into();
        args.thinking_profile = Some((args.model.clone(), vec![], Some(true)));
        assert_eq!(adopted_reasoning(&args), Some(true));
        assert!(reported(&args).is_none());
        assert_eq!(
            available(&mut args),
            LEVELS
                .iter()
                .map(|level| (*level).to_owned())
                .collect::<Vec<_>>()
        );
        assert_eq!(adopted_reasoning(&args), Some(true));
        assert!(reported(&args).is_none());
        assert_eq!(resolve(&mut args, "hIgH").unwrap(), "high");
        assert!(resolve(&mut args, "invalid").is_err());
    }

    #[test]
    fn cycle_uses_reasoning_flag_when_only_off_is_available() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = super::super::model_profiles::Profiles::parse(&serde_json::json!({
            "providers":{"anthropic":{"models":[
                {"id":"off-only", "reasoning":true,
                 "thinkingLevelMap":{"minimal":null,"low":null,"medium":null,"high":null}},
                {"id":"plain", "reasoning":false}
            ]}}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("anthropic").unwrap();
        args.model = "off-only".into();
        args.thinking = Some("off".into());
        assert_eq!(available(&mut args), ["off"]);
        assert_eq!(cycle(&mut args).unwrap().as_deref(), Some("off"));
        assert!(!args.session.exists());
        assert!(args.selection_events.is_empty());

        args.model = "plain".into();
        assert_eq!(cycle(&mut args).unwrap(), None);
        assert!(!args.session.exists());
    }

    #[test]
    fn cycling_unspecified_to_off_persists_without_duplicate_hook() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.thinking = None;
        args.thinking_profile = Some((args.model.clone(), vec!["off".into()], Some(true)));

        assert_eq!(cycle(&mut args).unwrap().as_deref(), Some("off"));
        assert_eq!(args.thinking.as_deref(), Some("off"));
        let session = Session::open(&args.session).unwrap();
        assert_eq!(
            session.model_selection(),
            Some((args.model.clone(), Some("off".into())))
        );
        drop(session);
        // Native treats an unspecified level as off for hook comparisons.
        assert!(args.selection_events.is_empty());
        let before = std::fs::read(&args.session).unwrap();
        assert_eq!(cycle(&mut args).unwrap().as_deref(), Some("off"));
        assert_eq!(std::fs::read(&args.session).unwrap(), before);
        assert!(args.selection_events.is_empty());
    }

    #[test]
    fn declared_reasoning_displays_discovered_anthropic_capabilities() {
        use clap::Parser;
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        for (capabilities, expected, discovered) in [
            (
                serde_json::json!({}),
                vec!["off", "minimal", "low", "medium", "high"],
                false,
            ),
            (
                serde_json::json!({"thinking":{"supported":false}}),
                vec!["off"],
                true,
            ),
            (
                serde_json::json!({"thinking":{"supported":true,"types":{"adaptive":{"supported":true},"disabled":{"supported":true}}},"effort":{"low":{"supported":true},"high":{"supported":true}}}),
                vec!["off", "low", "high"],
                true,
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                let body = serde_json::json!({"id":"fixture-model","capabilities":capabilities})
                    .to_string();
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            });
            let mut args = Cli::try_parse_from([
                "pi",
                "--provider",
                "anthropic",
                "--model",
                "fixture-model",
                "--endpoint",
                &endpoint,
                "--api-key",
                "fixture",
            ])
            .unwrap();
            let directory = tempfile::tempdir().unwrap();
            args.session = directory.path().join("session.jsonl");
            args.thinking = None;
            args.model_profiles =
                super::super::model_profiles::Profiles::parse(&serde_json::json!({
                    "providers":{"anthropic":{"models":[{"id":"fixture-model","reasoning":true}]}}
                }))
                .unwrap();
            args.provider = args.model_profiles.provider("anthropic").unwrap();
            assert_eq!(available(&mut args), expected);
            if discovered {
                assert_eq!(reported(&args).unwrap(), expected);
            } else {
                assert!(reported(&args).is_none());
            }
            if expected == ["off"] {
                assert_eq!(adopted_reasoning(&args), Some(false));
                assert_eq!(cycle(&mut args).unwrap(), None);
                assert!(!args.session.exists());
                assert!(args.selection_events.is_empty());
            }
            server.join().unwrap();
        }
    }

    #[test]
    fn configured_anthropic_reasoning_without_map_supports_default_levels() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.session = directory.path().join("session.jsonl");
        args.model_profiles = super::super::model_profiles::Profiles::parse(&serde_json::json!({
            "providers": {"anthropic": {"models": [
                {"id":"custom-reasoning", "reasoning":true},
                {"id":"custom-plain", "reasoning":false},
                {"id":"custom-mapped", "reasoning":true,
                 "thinkingLevelMap":{"off":null, "medium":null, "xhigh":"high"}}
            ]}}
        }))
        .unwrap();
        args.provider = args.model_profiles.provider("anthropic").unwrap();
        args.model = "custom-reasoning".into();
        args.thinking = Some("high".into());
        adjust(&mut args);
        assert_eq!(args.thinking.as_deref(), Some("high"));
        assert_eq!(
            available(&mut args),
            ["off", "minimal", "low", "medium", "high"]
        );
        assert_eq!(cycle(&mut args).unwrap().as_deref(), Some("off"));
        assert_eq!(cycle(&mut args).unwrap().as_deref(), Some("minimal"));

        args.model = "custom-plain".into();
        assert_eq!(available(&mut args), ["off"]);
        args.model = "custom-mapped".into();
        assert_eq!(available(&mut args), ["minimal", "low", "high", "xhigh"]);
    }

    #[test]
    fn vercel_reasoning_model_retains_offline_thinking_level() {
        use clap::Parser;
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&serde_json::json!({})).unwrap();
        args.provider = args.model_profiles.provider("vercel-ai-gateway").unwrap();
        args.model = "alibaba/qwen-3-14b".into();
        args.thinking = Some("high".into());
        adjust(&mut args);
        assert_eq!(args.thinking.as_deref(), Some("high"));
    }

    #[test]
    fn bedrock_thinking_levels_follow_offline_model_capabilities() {
        use clap::Parser;
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&serde_json::json!({})).unwrap();
        args.provider = args.model_profiles.provider("amazon-bedrock").unwrap();
        args.model = "anthropic.claude-sonnet-4-5-20250929-v1:0".into();
        args.thinking = Some("high".into());
        adjust(&mut args);
        assert_eq!(args.thinking.as_deref(), Some("high"));
        assert!(available(&mut args).contains(&"medium".into()));
        args.model = "global.anthropic.claude-opus-4-8".into();
        assert!(available(&mut args).contains(&"xhigh".into()));
        args.model = "amazon.nova-lite-v1:0".into();
        assert_eq!(available(&mut args), vec!["off".to_owned()]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&serde_json::json!({"providers":{"amazon-bedrock":{"models":[{"id":"opaque", "name":"Claude Fable 5", "reasoning":true, "thinkingLevelMap":{"high":"high"}}]}}})).unwrap();
        args.provider = args.model_profiles.provider("amazon-bedrock").unwrap();
        args.model = "opaque".into();
        let levels = available(&mut args);
        assert!(!levels.contains(&"off".into()));
        assert!(levels.contains(&"low".into()));
        args.thinking = Some("off".into());
        adjust(&mut args);
        assert_ne!(args.thinking.as_deref(), Some("off"));
    }

    #[test]
    fn clamp_prefers_supported_higher_levels_before_lower_levels() {
        let toggle = vec!["off".into(), "high".into()];
        assert_eq!(clamp("low", &toggle), "high");
        assert_eq!(clamp("max", &toggle), "high");
        assert_eq!(clamp("off", &toggle), "off");
        let required = vec!["low".into(), "medium".into(), "focused".into()];
        assert_eq!(clamp("off", &required), "low");
        assert_eq!(clamp("focused", &required), "focused");
        assert_eq!(clamp("max", &required), "medium");
    }
}
