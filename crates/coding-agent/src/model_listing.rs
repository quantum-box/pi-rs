//! Provider-backed model catalog presentation.
use pi_rs::Result;
use pi_rs::ollama::ModelDetails;
use serde_json::{Value, json};

use super::{Cli, OutputMode, model_selection, output};

pub(super) async fn list(args: &Cli, search: &str) -> Result<()> {
    let mut catalogs = if args.connection_explicit {
        vec![
            model_selection::listing_catalog(
                args,
                args.provider.clone(),
                args.allow_model_probes()
                    || (args.model_profiles.warning().is_some()
                        && args.allow_endpoint_probes(args.endpoint_for(&args.provider))),
            )
            .await?,
        ]
    } else {
        model_selection::listing_catalogs(
            args,
            true,
            super::operation_models::LlamaCachePolicy::ReadWrite,
        )
        .await
        .unwrap_or_default()
    };
    let json_mode = args.mode == Some(OutputMode::Json);
    let collator = if json_mode {
        None
    } else {
        let locale = super::locale::select(|key| std::env::var(key).ok());
        Some(super::locale::collator(&locale).map_err(|error| {
            pi_rs::Error::Config(format!("Cannot initialize model collation: {error}"))
        })?)
    };
    let compare = |left: &str, right: &str| {
        collator
            .as_ref()
            .map_or_else(|| left.cmp(right), |collator| collator.compare(left, right))
    };
    catalogs.sort_by(|left, right| compare(left.provider.id(), right.provider.id()));
    let catalog_empty = catalogs.iter().all(|catalog| catalog.models.is_empty());
    let mut rows = Vec::new();
    for catalog in catalogs {
        let provider = catalog.provider.id();
        let mut models: Vec<_> = catalog
            .models
            .iter()
            .filter_map(|id| {
                let metadata = args.model_metadata(&catalog.provider, id);
                let label = metadata
                    .as_ref()
                    .and_then(|model| model.label.as_deref())
                    .or_else(|| {
                        catalog
                            .llama_model(id)
                            .and_then(|model| model.label.as_deref())
                    });
                list_matches(search, provider, id, label).then_some((id, metadata))
            })
            .collect();
        models.sort_by(|(left, _), (right, _)| {
            model_selection::compare_rank(catalog.rank(left), catalog.rank(right))
                .then_with(|| compare(left, right))
        });
        let ids: Vec<_> = models.iter().map(|(id, _)| (*id).clone()).collect();
        let mut details = catalog.details(&ids, args).await;
        let radius = if json_mode {
            catalog.discovered_radius_catalog().await
        } else {
            None
        };
        for (model, configured) in models {
            let detail = details.remove(model);
            if json_mode {
                let name = catalog.display_name(model);
                let name = if name == model.as_str() {
                    configured
                        .as_ref()
                        .and_then(|metadata| metadata.name.as_deref())
                        .unwrap_or(name)
                } else {
                    name
                };
                let mut row = json!({
                    "type":"model", "model":model, "name":name,
                    "provider":provider,
                });
                if let Some(metadata) = catalog.llama_model(model) {
                    if let Some(rank) = metadata.rank {
                        row["rank"] = json!(rank);
                    }
                    if let Some(label) = &metadata.label {
                        row["label"] = json!(label);
                    }
                }
                if let Some(metadata) = &configured {
                    metadata.apply_catalog_metadata(&mut row);
                }
                if let Some(metadata) = radius.as_ref().and_then(|radius| radius.metadata(model)) {
                    metadata.apply(configured.as_ref(), &mut row);
                }
                output(with_details(row, detail.as_ref()));
            } else {
                rows.push(table_row(provider, model.clone(), detail.as_ref()));
            }
        }
    }
    if !json_mode {
        if catalog_empty {
            println!("No models available.");
        } else if rows.is_empty() {
            println!("No models matching \"{search}\"");
        } else {
            println!("{}", table(rows));
        }
    }
    Ok(())
}

// Pi's fuzzy filter retries ASCII letter/digit tokens in the opposite order
// when their normal subsequence does not match. Search uses the provider, ID
// and optional label. Display names are separate from labels.
fn list_matches(search: &str, provider: &str, model: &str, label: Option<&str>) -> bool {
    let mut candidate = format!("{provider} {model}");
    if let Some(label) = label.filter(|label| !label.is_empty()) {
        candidate.push(' ');
        candidate.push_str(label);
    }
    search
        .split(|c: char| ((c.is_whitespace() && c != '\u{85}') || c == '\u{feff}') || c == '/')
        .filter(|token| !token.is_empty())
        .all(|token| {
            if model_selection::fuzzy(token, &candidate) {
                return true;
            }
            let token = token.to_lowercase();
            let bytes = token.as_bytes();
            let split = bytes.iter().position(|c| !c.is_ascii_alphabetic());
            let split = split
                .filter(|&i| i > 0 && i < bytes.len() && bytes[i..].iter().all(u8::is_ascii_digit))
                .or_else(|| {
                    let i = bytes.iter().position(|c| !c.is_ascii_digit())?;
                    (i > 0 && i < bytes.len() && bytes[i..].iter().all(u8::is_ascii_alphabetic))
                        .then_some(i)
                });
            split.is_some_and(|i| {
                model_selection::fuzzy(&format!("{}{}", &token[i..], &token[..i]), &candidate)
            })
        })
}

pub(super) fn with_details(mut model: Value, details: Option<&ModelDetails>) -> Value {
    if let Some(details) = details
        && let Ok(Value::Object(fields)) = serde_json::to_value(details)
        && let Value::Object(model) = &mut model
    {
        model.extend(fields);
    }
    model
}

fn format_tokens(tokens: u32) -> String {
    let (scale, unit) = if tokens >= 1_000_000 {
        (1_000_000, "M")
    } else if tokens >= 1000 {
        (1000, "K")
    } else {
        return tokens.to_string();
    };
    if tokens % scale == 0 {
        format!("{}{unit}", tokens / scale)
    } else {
        let scaled = f64::from(tokens) / f64::from(scale);
        // JavaScript toFixed rounds exact ties up. Rust already rounds .75 up.
        let scaled = if scaled.fract() == 0.25 {
            scaled.next_up()
        } else {
            scaled
        };
        format!("{scaled:.1}{unit}")
    }
}

fn capability(value: Option<bool>) -> &'static str {
    match value {
        Some(true) => "yes",
        Some(false) => "no",
        None => "?",
    }
}

fn table_row(provider: &str, model: String, info: Option<&ModelDetails>) -> [String; 6] {
    [
        provider.into(),
        model_selection::display_model_id(provider, &model).into(),
        info.and_then(|info| info.context_window)
            .map_or_else(|| "?".into(), format_tokens),
        info.and_then(|info| info.max_output_tokens)
            .map_or_else(|| "?".into(), format_tokens),
        capability(info.and_then(|info| info.reasoning)).into(),
        capability(info.and_then(|info| info.images)).into(),
    ]
}

fn table(mut rows: Vec<[String; 6]>) -> String {
    rows.insert(
        0,
        [
            "provider", "model", "context", "max-out", "thinking", "images",
        ]
        .map(str::to_owned),
    );
    let mut widths = [0; 6];
    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(cell.encode_utf16().count());
        }
    }
    rows.iter()
        .map(|row| {
            row.iter()
                .zip(widths)
                .map(|(cell, width)| {
                    format!("{cell}{}", " ".repeat(width - cell.encode_utf16().count()))
                })
                .collect::<Vec<_>>()
                .join("  ")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fuzzy_list_search_matches_pi_token_swaps_and_searchable_fields() {
        assert!(list_matches("p2", "ollama", "nova-2p", None));
        assert!(list_matches(
            "oll draft",
            "ollama",
            "nova-2p",
            Some("Draft model")
        ));
        assert!(list_matches("2p", "ollama", "nova-p2", None));
        assert!(list_matches("K2", "ollama", "nova-2k", None));
        assert!(list_matches("oll / p2", "ollama", "nova-2p", None));
        assert!(list_matches("OLL\u{feff}p2", "ollama", "nova-2p", None));
        assert!(!list_matches("p2", "ollama", "nova-4x", None));
        assert!(!list_matches("p-2", "ollama", "nova-2p", None));
        assert!(!list_matches("SparkName", "ollama", "nova-2p", None));
        assert!(!list_matches("oll\u{85}p2", "ollama", "nova-2p", None));
    }

    #[test]
    fn token_format_uses_pi_decimal_rounding() {
        for (tokens, expected) in [
            (1_250, "1.3K"),
            (1_150, "1.1K"),
            (1_750, "1.8K"),
            (1_250_000, "1.3M"),
            (131_072, "131.1K"),
        ] {
            assert_eq!(format_tokens(tokens), expected, "{tokens}");
        }
    }

    #[test]
    fn table_distinguishes_missing_metadata_from_reported_capabilities() {
        let details = ModelDetails {
            context_window: Some(131_072),
            max_output_tokens: None,
            reasoning: Some(true),
            images: Some(false),
            thinking_levels: None,
        };
        let result = table(vec![
            table_row("ollama", "日本語".into(), Some(&details)),
            table_row("ollama", "fallback".into(), None),
        ]);
        let rows: Vec<_> = result.lines().collect();
        assert!(rows[0].contains("max-out"));
        assert!(rows[1].contains("131.1K"));
        assert!(rows[1].contains("yes") && rows[1].contains("no"));
        assert_eq!(rows[2].matches('?').count(), 4);
        assert!(
            rows.iter()
                .all(|row| row.encode_utf16().count() == rows[0].encode_utf16().count())
        );
    }
}
