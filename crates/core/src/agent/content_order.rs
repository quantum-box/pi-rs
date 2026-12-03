use crate::{EnrichedModelEvent, ModelEvent};
use std::collections::{HashMap, HashSet};

/// Positions in the assistant content array are assigned when a block appears,
/// independently of the provider's stream index or completion order.
#[derive(Default)]
pub(super) struct ContentOrder {
    next: u64,
    legacy: Option<LegacyBlock>,
    text: HashSet<u64>,
    reasoning: HashSet<u64>,
    tools: HashMap<u64, u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LegacyBlock {
    Text,
    Reasoning,
}

impl ContentOrder {
    pub(super) fn observe(&mut self, event: &EnrichedModelEvent) {
        use EnrichedModelEvent::*;
        match event {
            TextStart { index } | TextDelta { index, .. } | TextEnd { index, .. } => {
                if self.text.insert(*index) {
                    self.allocate(None);
                }
            }
            ReasoningStart { index }
            | ReasoningDelta { index, .. }
            | ReasoningEnd { index, .. } => {
                if self.reasoning.insert(*index) {
                    self.allocate(None);
                }
            }
            Legacy(ModelEvent::Text(text)) if !text.is_empty() => {
                self.observe_legacy(LegacyBlock::Text);
            }
            Legacy(ModelEvent::Reasoning(text)) if !text.is_empty() => {
                self.observe_legacy(LegacyBlock::Reasoning);
            }
            _ => {}
        }
    }

    pub(super) fn tool(&mut self, provider_index: u64, hint: Option<u64>) -> u64 {
        if let Some(&index) = self.tools.get(&provider_index) {
            return index;
        }
        let index = self.allocate(hint);
        self.tools.insert(provider_index, index);
        index
    }

    fn observe_legacy(&mut self, kind: LegacyBlock) {
        if self.legacy != Some(kind) {
            self.allocate(None);
            self.legacy = Some(kind);
        }
    }

    fn allocate(&mut self, hint: Option<u64>) -> u64 {
        let index = hint.unwrap_or(self.next);
        self.next = self.next.max(index.saturating_add(1));
        self.legacy = None;
        index
    }
}
