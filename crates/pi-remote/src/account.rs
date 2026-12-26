//! Tachyon's list of this person's Macs. Sign-in stays with the Tachyon CLI.
use std::time::Duration;

use pi_rs_core::{Error, Result};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
pub(crate) struct Account {
    client: reqwest::Client,
    api: String,
    pub relay: String,
    cli: std::path::PathBuf,
}

#[derive(Deserialize)]
pub(crate) struct Hosts {
    pub enabled: bool,
    pub hosts: Vec<RegisteredHost>,
}

#[derive(Deserialize)]
pub(crate) struct RegisteredHost {
    pub id: String,
    pub public_key: String,
    pub clients: Vec<crate::store::Client>,
}

#[derive(Deserialize)]
struct Receipt {
    host: Option<RegisteredHost>,
    ticket: Option<Ticket>,
}

#[derive(Deserialize)]
struct Ticket {
    ticket: String,
}

/// Connection targets only; whether remote runs is a setting.
fn target(name: &str, default: &str) -> Result<String> {
    let Ok(value) = std::env::var(name) else {
        return Ok(default.into());
    };
    let url =
        reqwest::Url::parse(&value).map_err(|_| Error::Config(format!("{name} is not a URL")))?;
    let local = matches!(url.host_str(), Some("127.0.0.1" | "localhost"));
    // A bearer token and tickets travel here.
    if !matches!(url.scheme(), "https" | "wss") && !local {
        return Err(Error::Config(format!("{name} must use TLS")));
    }
    Ok(value.trim_end_matches('/').into())
}

impl Account {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|error| Error::Config(error.to_string()))?,
            api: target("TACHYON_API_URL", "https://api.n1.tachy.one")?,
            relay: target("TACHYON_REALTIME_URL", "wss://tachyon-realtime.txcloud.app")?,
            cli: cli(),
        })
    }

    async fn run(&self, arguments: &[&str]) -> Result<String> {
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(&self.cli)
                .args(arguments)
                .stdin(std::process::Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| Error::Config("the Tachyon CLI did not answer".into()))?
        .map_err(|_| {
            Error::Config(
                "the Tachyon CLI is required; install `tachyon` and run `tachyon auth login`"
                    .into(),
            )
        })?;
        if !output.status.success() {
            return Err(Error::Config(
                "sign in with `tachyon auth login` to use remote".into(),
            ));
        }
        String::from_utf8(output.stdout)
            .map(|text| text.trim().to_owned())
            .map_err(|_| Error::Config("unexpected output of the Tachyon CLI".into()))
    }

    /// The tenant of the active profile, which `*` marks.
    pub async fn tenant(&self) -> Result<String> {
        active_tenant(&self.run(&["auth", "list"]).await?).ok_or_else(|| {
            Error::Config(
                "no active Tachyon profile; run `tachyon auth login` or pass --tenant".into(),
            )
        })
    }

    async fn send(&self, tenant: &str, body: Option<Value>) -> Result<reqwest::Response> {
        let token = self.run(&["auth", "token"]).await?;
        let url = format!("{}/v1/ai/remote-hosts", self.api);
        let request = match body {
            Some(body) => self.client.post(url).json(&body),
            None => self.client.get(url),
        };
        let response = request
            .bearer_auth(token)
            .header("x-operator-id", tenant)
            .send()
            .await
            // The error text can name the URL but never the token.
            .map_err(|error| {
                Error::Config(format!("Tachyon is unreachable: {}", error.without_url()))
            })?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let message = response
            .json::<Value>()
            .await
            .ok()
            .and_then(|body| {
                ["message", "error"]
                    .iter()
                    .find_map(|key| body[*key].as_str().map(str::to_owned))
            })
            .unwrap_or_default();
        Err(Error::Config(format!(
            "Tachyon refused ({status}): {message}"
        )))
    }

    pub async fn hosts(&self, tenant: &str) -> Result<Hosts> {
        read(self.send(tenant, None).await?).await
    }

    async fn change(&self, tenant: &str, body: Value) -> Result<Receipt> {
        read(self.send(tenant, Some(body)).await?).await
    }

    pub async fn register(&self, tenant: &str, label: &str, key: &str) -> Result<RegisteredHost> {
        self.change(
            tenant,
            json!({"action":"register","label":label,"public_key":key}),
        )
        .await?
        .host
        .ok_or_else(unexpected)
    }

    pub async fn pair(
        &self,
        tenant: &str,
        host: &str,
        label: &str,
        key: &str,
    ) -> Result<RegisteredHost> {
        self.change(
            tenant,
            json!({"action":"pair","host_id":host,"label":label,"public_key":key}),
        )
        .await?
        .host
        .ok_or_else(unexpected)
    }

    pub async fn unpair(&self, tenant: &str, host: &str, client: &str) -> Result<()> {
        self.change(
            tenant,
            json!({"action":"unpair","host_id":host,"client_id":client}),
        )
        .await
        .map(|_| ())
    }

    pub async fn ticket(&self, tenant: &str, host: &str, key: &str) -> Result<String> {
        self.change(
            tenant,
            json!({"action":"ticket","host_id":host,"role":"host","public_key":key}),
        )
        .await?
        .ticket
        .map(|ticket| ticket.ticket)
        .ok_or_else(unexpected)
    }
}

async fn read<T: serde::de::DeserializeOwned>(response: reqwest::Response) -> Result<T> {
    response.json().await.map_err(|_| unexpected())
}

fn unexpected() -> Error {
    Error::Config("unexpected answer from Tachyon".into())
}

/// A background process can start with a shorter PATH than the shell's.
fn cli() -> std::path::PathBuf {
    let home = std::env::var_os("HOME")
        .map(|home| std::path::PathBuf::from(home).join(".local/bin/tachyon"));
    let on_path = std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path).any(|directory| directory.join("tachyon").is_file())
    });
    match home {
        Some(path) if !on_path && path.is_file() => path,
        _ => "tachyon".into(),
    }
}

fn active_tenant(list: &str) -> Option<String> {
    list.lines()
        .find_map(|line| line.trim_start().strip_prefix("* "))?
        .split_whitespace()
        .find(|word| word.starts_with("tn_"))
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_active_profile_names_the_tenant() {
        let list = "  PROFILE  TENANT\n  a        tn_01a\n* default  tn_01b\n";
        assert_eq!(super::active_tenant(list).as_deref(), Some("tn_01b"));
        assert_eq!(super::active_tenant("  a tn_01a\n"), None);
        assert_eq!(super::active_tenant("* a\n"), None);
    }
}
