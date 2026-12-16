use crate::{Error, Result};
use http::HeaderValue;
use serde::{Deserialize, Serialize};

/// The form of the default User-Agent for native model requests.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UserAgentMode {
    Short,
    #[default]
    Detailed,
    Custom(String),
}

/// Identifies the calling application on supported native model transports.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientIdentity {
    /// Defaults to the detailed form.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<UserAgentMode>,
    /// Product version in the detailed form. Defaults to the Rust SDK version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Trailing product token such as `my-app/1.2`. Empty omits the token.
    /// Defaults to `pi-rs-sdk`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
}

impl ClientIdentity {
    /// Format the identity. Browser transports should leave User-Agent to the browser.
    pub fn format_user_agent(&self) -> String {
        let mut value = match &self.user_agent {
            Some(UserAgentMode::Custom(value)) => return value.clone(),
            Some(UserAgentMode::Short) => "pi-rs".to_owned(),
            Some(UserAgentMode::Detailed) | None => {
                let version = self.version.as_deref().unwrap_or(env!("CARGO_PKG_VERSION"));
                if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
                    format!("pi-rs/{version} (browser)")
                } else {
                    let (os, arch) = (std::env::consts::OS, std::env::consts::ARCH);
                    format!("pi-rs/{version} ({os}; rust; {arch})")
                }
            }
        };
        let client = self.client.as_deref().unwrap_or("pi-rs-sdk");
        if !client.is_empty() {
            value.push(' ');
            value.push_str(client);
        }
        value
    }

    /// Validate the native request header. On browser WASM the browser supplies it.
    #[doc(hidden)]
    pub fn native_user_agent(&self) -> Result<Option<HeaderValue>> {
        if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
            return Ok(None);
        }
        HeaderValue::from_str(&self.format_user_agent())
            .map(Some)
            .map_err(|_| Error::Config("invalid model User-Agent".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_default_detailed_and_overridden_client_tokens() {
        let default = ClientIdentity::default();
        let environment = if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
            "browser".to_owned()
        } else {
            format!("{}; rust; {}", std::env::consts::OS, std::env::consts::ARCH)
        };
        assert_eq!(
            default.format_user_agent(),
            format!(
                "pi-rs/{} ({environment}) pi-rs-sdk",
                env!("CARGO_PKG_VERSION")
            )
        );
        let mut identity = ClientIdentity {
            version: Some("1.2.3".into()),
            client: Some("embedder/4.5".into()),
            ..default
        };
        assert_eq!(
            identity.format_user_agent(),
            format!("pi-rs/1.2.3 ({environment}) embedder/4.5")
        );
        identity.client = Some(String::new());
        assert_eq!(
            identity.format_user_agent(),
            format!("pi-rs/1.2.3 ({environment})")
        );
    }

    #[test]
    fn formats_short_and_custom_modes() {
        let mut identity = ClientIdentity {
            user_agent: Some(UserAgentMode::Short),
            version: Some("9.9.9".into()),
            ..Default::default()
        };
        assert_eq!(identity.format_user_agent(), "pi-rs pi-rs-sdk");
        identity.client = Some("embedder/4.5".into());
        assert_eq!(identity.format_user_agent(), "pi-rs embedder/4.5");
        identity.client = Some(String::new());
        assert_eq!(identity.format_user_agent(), "pi-rs");
        identity.client = Some("unused".into());
        identity.user_agent = Some(UserAgentMode::Custom("exact-value/1".into()));
        assert_eq!(identity.format_user_agent(), "exact-value/1");
    }

    #[test]
    fn native_header_validates_wire_value_and_browser_leaves_it_unset() {
        let identity = ClientIdentity {
            user_agent: Some(UserAgentMode::Custom("invalid\r\nvalue".into())),
            ..Default::default()
        };
        if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
            assert_eq!(identity.native_user_agent().unwrap(), None);
            assert_eq!(ClientIdentity::default().native_user_agent().unwrap(), None);
        } else {
            assert!(identity.native_user_agent().is_err());
        }
    }
}
