//! Bounded, read-only previews of input still waiting for delivery.
use super::{Error, InputMode, RpcInputContext, Scheduler, Submission, Uuid, Value, json};

const MAX_ROWS: usize = 8;
const MAX_CHARS: usize = 256;

pub(super) fn snapshot(
    scheduler: &Scheduler,
    id: Uuid,
    _context: &RpcInputContext,
) -> Result<Value, Error> {
    #[cfg(feature = "experimental-compaction-deferred")]
    let (state, deferred) = match _context.deferred.authority() {
        Ok(authority) => scheduler.foreground_pending_compaction_inputs(authority, MAX_ROWS)?,
        Err(_) => (scheduler.conversation(id)?, Default::default()),
    };
    #[cfg(not(feature = "experimental-compaction-deferred"))]
    let state = scheduler.conversation(id)?;

    let mut inputs = Vec::new();
    let mut ordinary = 0;
    // Match the terminal's restore order without copying attachment payloads.
    for (mode, name) in [
        (InputMode::Steer, "steer"),
        (InputMode::FollowUp, "followUp"),
    ] {
        for (_, input) in state.queued_inputs().filter(|(kind, _)| *kind == mode) {
            ordinary += 1;
            if inputs.len() < MAX_ROWS {
                inputs.push(preview(input, name));
            }
        }
        #[cfg(feature = "experimental-compaction-deferred")]
        for input in deferred.rows.iter().filter(|input| input.mode == mode) {
            if inputs.len() == MAX_ROWS {
                break;
            }
            let mut row = preview_row(&input.text, input.image_count, name);
            if !input.editable {
                row["editable"] = json!(false);
            }
            inputs.push(row);
        }
    }
    #[cfg(feature = "experimental-compaction-deferred")]
    let (total, editable) = (ordinary + deferred.total, ordinary + deferred.editable);
    #[cfg(not(feature = "experimental-compaction-deferred"))]
    let (total, editable) = (ordinary, ordinary);
    let mut data = json!({"sessionId": state.id, "total": total, "inputs": inputs});
    if editable < total {
        data["editable"] = json!(editable);
    }
    Ok(data)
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
    preview_row(text, images, mode)
}

fn preview_row(text: &str, images: usize, mode: &str) -> Value {
    let mut chars = text.chars().take_while(|ch| *ch != '\n');
    let mut preview = chars.by_ref().take(MAX_CHARS).collect::<String>();
    if chars.next().is_some() {
        preview.push('…');
    }
    json!({"inputMode": mode, "text": preview, "imageCount": images})
}
