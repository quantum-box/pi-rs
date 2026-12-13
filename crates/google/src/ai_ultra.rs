//! Fixed model catalog for the Google AI Ultra plan.

pub const AI_ULTRA_PROVIDER_ID: &str = "google-ai-ultra";
pub const AI_ULTRA_PROVIDER_NAME: &str = "Google AI Ultra plan";
pub const AI_ULTRA_DEFAULT_MODEL: &str = "gemini-4-hydrogen";
pub const AI_ULTRA_CONTEXT_WINDOW: u32 = 1_048_576;
pub const AI_ULTRA_MAX_TOKENS: u32 = 65_536;
pub const AI_ULTRA_MAX_REQUEST_BYTES: u64 = 100 * 1024 * 1024;
pub const AI_ULTRA_MAX_IMAGES: u32 = 3_600;

/// A reasoning model with text and image inputs. The plan covers usage costs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AiUltraModel {
    pub id: &'static str,
    pub name: &'static str,
    pub thinking_levels: &'static [&'static str],
}

const GEMINI_4_XHIGH: &[&str] = &["low", "medium", "high", "xhigh"];
const GEMINI_4: &[&str] = &["low", "medium", "high"];
const FLASH_LITE: &[&str] = &["minimal", "low", "medium", "high"];

const AI_ULTRA_MODELS: &[AiUltraModel] = &[
    AiUltraModel {
        id: AI_ULTRA_DEFAULT_MODEL,
        name: "Gemini 4 Hydrogen",
        thinking_levels: GEMINI_4_XHIGH,
    },
    AiUltraModel {
        id: "gemini-4-neon",
        name: "Gemini 4 Neon",
        thinking_levels: GEMINI_4_XHIGH,
    },
    AiUltraModel {
        id: "gemini-4-carbon",
        name: "Gemini 4 Carbon",
        thinking_levels: GEMINI_4,
    },
    AiUltraModel {
        id: "gemini-3.5-flash-lite",
        name: "Gemini 3.5 Flash-Lite",
        thinking_levels: FLASH_LITE,
    },
];

/// Get the plan's fixed Interactions catalog without credentials or model discovery.
pub fn ai_ultra_models() -> &'static [AiUltraModel] {
    AI_ULTRA_MODELS
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interactions_thinking_levels;

    #[test]
    fn fixed_ultra_catalog_matches_the_upstream_plan() {
        let models = ai_ultra_models();
        assert_eq!(AI_ULTRA_DEFAULT_MODEL, "gemini-4-hydrogen");
        assert_eq!(AI_ULTRA_CONTEXT_WINDOW, 1_048_576);
        assert_eq!(AI_ULTRA_MAX_TOKENS, 65_536);
        assert_eq!(AI_ULTRA_MAX_REQUEST_BYTES, 104_857_600);
        assert_eq!(AI_ULTRA_MAX_IMAGES, 3_600);
        assert_eq!(
            models
                .iter()
                .map(|model| (model.id, model.name, model.thinking_levels))
                .collect::<Vec<_>>(),
            [
                (
                    "gemini-4-hydrogen",
                    "Gemini 4 Hydrogen",
                    &["low", "medium", "high", "xhigh"][..],
                ),
                (
                    "gemini-4-neon",
                    "Gemini 4 Neon",
                    &["low", "medium", "high", "xhigh"],
                ),
                (
                    "gemini-4-carbon",
                    "Gemini 4 Carbon",
                    &["low", "medium", "high"],
                ),
                (
                    "gemini-3.5-flash-lite",
                    "Gemini 3.5 Flash-Lite",
                    &["minimal", "low", "medium", "high"],
                ),
            ],
        );
        for model in models {
            assert_eq!(
                interactions_thinking_levels(&format!("models/{}", model.id)),
                Some(model.thinking_levels),
            );
        }
        assert_eq!(interactions_thinking_levels("gemini-4-argon"), None);
    }
}
