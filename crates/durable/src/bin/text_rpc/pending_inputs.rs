//! Bounded, read-only previews of ordinary input still waiting for delivery.
use super::{Conversation, InputMode, Submission, Value, json};

const MAX_ROWS: usize = 8;
const MAX_CHARS: usize = 256;

pub(super) fn snapshot(state: &Conversation) -> Value {
    let mut inputs = Vec::new();
    let mut total = 0;
    // Match the terminal's restore order without copying attachment payloads.
    for (mode, name) in [
        (InputMode::Steer, "steer"),
        (InputMode::FollowUp, "followUp"),
    ] {
        for (_, input) in state.queued_inputs().filter(|(kind, _)| *kind == mode) {
            total += 1;
            if inputs.len() < MAX_ROWS {
                inputs.push(preview(input, name));
            }
        }
    }
    json!({"sessionId": state.id, "total": total, "inputs": inputs})
}

fn preview(input: &Submission, mode: &str) -> Value {
    let blocks = input
        .input_blocks
        .as_ref()
        .map_or(&[][..], |value| value.blocks.as_slice());
    let images = blocks
        .iter()
        .filter(|block| block["type"] == "image")
        .count();
    let text = blocks
        .iter()
        .find_map(|block| block["text"].as_str())
        .unwrap_or(&input.content);
    let mut chars = text.chars().take_while(|ch| *ch != '\n');
    let mut preview = chars.by_ref().take(MAX_CHARS).collect::<String>();
    if chars.next().is_some() {
        preview.push('…');
    }
    json!({"inputMode": mode, "text": preview, "imageCount": images})
}
