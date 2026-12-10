use pi_rs::{Error, Result};
use reqwest::Url;
use serde::Deserialize;

use super::{Cli, Operations};

pub(crate) fn target(value: &str) -> Result<String> {
    let value = value.trim();
    let (repository, quantization) = value
        .split_once(':')
        .map_or((value, None), |(repository, quantization)| {
            (repository, Some(quantization))
        });
    if valid_repository(repository)
        && quantization.is_none_or(|quantization| {
            !quantization.is_empty()
                && quantization.len() <= 32
                && quantization
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
    {
        return Ok(value.to_owned());
    }
    Err(Error::Config("Enter owner/repo or owner/repo:quant".into()))
}

fn valid_repository(id: &str) -> bool {
    let part = |part: &str| {
        !part.is_empty()
            && part.len() <= 96
            && !part.starts_with(['.', '-'])
            && !part.ends_with(['.', '-'])
            && !part.contains("..")
            && !part.contains("--")
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    };
    id.split_once('/')
        .is_some_and(|(owner, repository)| part(owner) && part(repository))
}

pub(crate) async fn search(args: &Cli, query: &str) -> Result<Vec<String>> {
    let official = Url::parse("https://huggingface.co/api/models").expect("fixed Hub URL");
    #[cfg(debug_assertions)]
    let fixture = std::env::var("PI_RS_TEST_LLAMA_HUB_URL")
        .ok()
        .and_then(|value| Url::parse(&value).ok())
        .filter(|url| {
            Cli::is_loopback_endpoint(url.as_str())
                && matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
        .and_then(|mut url| {
            url.path_segments_mut()
                .ok()?
                .pop_if_empty()
                .extend(["api", "models"]);
            Some(url)
        });
    #[cfg(not(debug_assertions))]
    let fixture: Option<Url> = None;
    if args.offline && fixture.is_none() {
        return Err(Error::Config(
            "Hugging Face search is unavailable in offline mode".into(),
        ));
    }
    let use_hub_token = fixture.is_none();
    let mut url = fixture.unwrap_or(official);
    url.query_pairs_mut()
        .append_pair("search", query)
        .append_pair("filter", "gguf")
        .append_pair("sort", "downloads")
        .append_pair("direction", "-1")
        .append_pair("limit", "20");
    let mut request = Operations::route_http_client(
        &args.settings,
        args.model_timeout_secs,
        false,
        super::plain_http_loopback(&url),
    )?
    .get(url)
    .timeout(std::time::Duration::from_secs(15));
    if use_hub_token
        && let Some(token) = std::env::var("HF_TOKEN")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    {
        if !crate::model_auth::valid_key(&token) {
            return Err(Error::Config("Invalid Hugging Face read token".into()));
        }
        request = request.bearer_auth(token);
    }
    let error = |_| Error::Model("Could not read Hugging Face search results".into());
    let mut response = request.send().await.map_err(error)?;
    if !response.status().is_success() {
        return Err(Error::Model(format!(
            "Hugging Face search returned HTTP {}",
            response.status().as_u16()
        )));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(error)? {
        if body.len() + chunk.len() > 1024 * 1024 {
            return Err(Error::Model(
                "Hugging Face search response is too large".into(),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    #[derive(Deserialize)]
    struct Repository {
        id: Option<String>,
        #[serde(default)]
        private: bool,
    }
    let models: Vec<Repository> = serde_json::from_slice(&body)
        .map_err(|_| Error::Model("Invalid Hugging Face search results".into()))?;
    let mut seen = std::collections::BTreeSet::new();
    Ok(models
        .into_iter()
        .filter(|entry| !entry.private)
        .filter_map(|entry| entry.id)
        .filter(|id| valid_repository(id) && seen.insert(id.clone()))
        .take(20)
        .collect())
}
