//! Account for inline image bytes separately from the durable result envelope.
use super::DurableToolStep;
use base64::{Engine, engine::general_purpose::STANDARD};
use pi_rs_core::{CODE_MODE_MODEL_OPERATION, Outcome, ToolSpec};
use serde_json::Value;

const ENVELOPE_BYTES: usize = 64 * 1024;

/// Apply the same allowance to a completed result and its unsafe receipt.
/// Both envelopes still pay for their own headers and non-image fields.
#[derive(Clone, Copy, Default)]
pub(crate) struct ResultBudget {
    image_bytes: usize,
}

impl ResultBudget {
    pub(super) fn for_code_mode(
        spec: &ToolSpec,
        arguments: &Value,
        result: &DurableToolStep,
        authorized: impl FnOnce(Option<&ToolSpec>) -> bool,
    ) -> Result<Self, String> {
        let (field, child) = match spec.name.as_str() {
            "codemode" => ("content", None),
            CODE_MODE_MODEL_OPERATION if arguments["action"] == "generateImages" => {
                ("output", Some(spec))
            }
            _ => return Ok(Self::default()),
        };
        let DurableToolStep::Complete(
            Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. },
        ) = result
        else {
            return Ok(Self::default());
        };
        let Some(blocks) = data[field].as_array() else {
            return Ok(Self::default());
        };
        if !blocks.iter().any(|block| block["type"] == "image") || !authorized(child) {
            return Ok(Self::default());
        }
        let limit = crate::images::ImageLimits::default().max_bytes;
        let mut image_bytes = 0;
        for block in blocks.iter().filter(|block| block["type"] == "image") {
            let (Some(payload), Some(mime)) = (block["data"].as_str(), block["mimeType"].as_str())
            else {
                return Ok(Self::default());
            };
            // Bound the allocation before decoding. Standard base64 uses no
            // JSON escapes, so its length is also its encoded payload size.
            if payload.len() > limit - image_bytes {
                return Err(format!(
                    "Code Mode inline images exceed {limit} base64 bytes"
                ));
            }
            let Ok(bytes) = STANDARD.decode(payload) else {
                return Ok(Self::default());
            };
            // Match Code Mode's image(block) output signatures. Input
            // resizing has a separate policy that excludes e.g. APNG.
            let valid = match mime {
                "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
                "image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
                "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
                "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
                _ => false,
            };
            if !valid {
                return Ok(Self::default());
            }
            image_bytes += payload.len();
        }
        Ok(Self { image_bytes })
    }

    pub(super) fn allows(self, encoded_bytes: usize) -> bool {
        encoded_bytes <= ENVELOPE_BYTES + self.image_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(name: &str) -> ToolSpec {
        ToolSpec {
            name: name.into(),
            description: String::new(),
            parameters: json!({}),
        }
    }

    fn complete(data: Value) -> DurableToolStep {
        DurableToolStep::Complete(Outcome::Structured {
            data,
            attachments: vec![],
        })
    }

    fn gif() -> Value {
        json!({"type":"image", "mimeType":"image/gif", "data":"R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="})
    }

    #[test]
    fn only_the_inline_payload_gets_extra_space() {
        let len = gif()["data"].as_str().unwrap().len();
        let result = complete(json!({"content":[gif(), gif(), {"type":"text", "text":"AQID"}]}));
        let budget =
            ResultBudget::for_code_mode(&spec("codemode"), &Value::Null, &result, |child| {
                child.is_none()
            })
            .unwrap();
        assert!(budget.allows(ENVELOPE_BYTES + 2 * len));
        assert!(!budget.allows(ENVELOPE_BYTES + 2 * len + 1));
        let args = json!({"action":"generateImages"});
        let operation = spec(CODE_MODE_MODEL_OPERATION);
        let child = complete(json!({"output":[gif()], "other":gif()}));
        let budget = ResultBudget::for_code_mode(&operation, &args, &child, |model| {
            model == Some(&operation)
        })
        .unwrap();
        assert!(budget.allows(ENVELOPE_BYTES + len));
        assert!(!budget.allows(ENVELOPE_BYTES + len + 1));
    }

    #[test]
    fn output_signatures_do_not_apply_the_input_animation_filter() {
        let mut png = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
        png.extend([0; 17]);
        png.extend(b"\0\0\0\x08acTL");
        png.resize(ENVELOPE_BYTES, 0);
        assert_eq!(crate::images::detect_image_mime_type(&png), None);
        let image = json!({"type":"image","mimeType":"image/png","data":STANDARD.encode(png)});
        let args = json!({"action":"generateImages"});
        for (name, field) in [
            ("codemode", "content"),
            (CODE_MODE_MODEL_OPERATION, "output"),
        ] {
            let result = complete(json!({(field): [image]}));
            let size = serde_json::to_vec(&result).unwrap().len();
            assert!(size > ENVELOPE_BYTES);
            let budget =
                ResultBudget::for_code_mode(&spec(name), &args, &result, |_| true).unwrap();
            assert!(budget.allows(size));
        }
    }

    #[test]
    fn unrelated_calls_and_malformed_images_keep_the_ordinary_limit() {
        let result = complete(json!({"content":[gif()],"output":[gif()]}));
        let args = json!({"action":"generateImages"});
        let script = spec("codemode");
        let operation = spec(CODE_MODE_MODEL_OPERATION);
        for budget in [
            ResultBudget::for_code_mode(&script, &args, &result, |_| false),
            ResultBudget::for_code_mode(&spec("other"), &args, &result, |_| true),
            ResultBudget::for_code_mode(&operation, &args, &result, |_| false),
            ResultBudget::for_code_mode(&operation, &json!({"action":"classify"}), &result, |_| {
                true
            }),
            ResultBudget::for_code_mode(
                &script,
                &args,
                &complete(
                    json!({"content":[gif(), {"type":"image","mimeType":"image/png","data":"!"}]}),
                ),
                |_| true,
            ),
            ResultBudget::for_code_mode(
                &script,
                &args,
                &complete(
                    json!({"content":[{"type":"image","mimeType":"image/png","data":gif()["data"]}]}),
                ),
                |_| true,
            ),
        ] {
            let budget = budget.unwrap();
            assert!(budget.allows(ENVELOPE_BYTES));
            assert!(!budget.allows(ENVELOPE_BYTES + 1));
        }
    }

    #[test]
    fn aggregate_limit_and_text_limit_are_independent() {
        let cap = crate::images::ImageLimits::default().max_bytes;
        let mut block = gif();
        block["data"] = json!(format!("R0lGODlh{}", "A".repeat(cap / 2 - 8)));
        let mut blocks = vec![block; 2];
        let script = spec("codemode");
        let check = |blocks: &[Value]| {
            let result = complete(json!({"content": blocks}));
            ResultBudget::for_code_mode(&script, &Value::Null, &result, |_| true)
                .map(|budget| budget.allows(serde_json::to_vec(&result).unwrap().len()))
        };
        assert!(check(&blocks).unwrap());
        blocks.push(gif());
        assert!(check(&blocks).unwrap_err().contains("base64 bytes"));
        blocks[2] = json!({"type":"text", "text":"x".repeat(ENVELOPE_BYTES)});
        assert!(!check(&blocks).unwrap());
    }
}
