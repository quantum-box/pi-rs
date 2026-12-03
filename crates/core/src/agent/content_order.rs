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
    legacy_hints: HashMap<u64, LegacyHint>,
    occupied_prefix: u64,
    occupied_sparse: HashSet<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LegacyBlock {
    Text,
    Reasoning,
}

#[derive(Default)]
struct LegacyHint {
    reserved_by_start: bool,
    text: bool,
    reasoning: bool,
}

impl ContentOrder {
    pub(super) fn observe(&mut self, event: &EnrichedModelEvent, hint: Option<u64>) {
        use EnrichedModelEvent::*;
        match event {
            TextStart { index } | TextDelta { index, .. } | TextEnd { index, .. } => {
                if self.text.insert(*index) {
                    self.allocate(hint);
                }
            }
            ReasoningStart { index }
            | ReasoningDelta { index, .. }
            | ReasoningEnd { index, .. } => {
                if self.reasoning.insert(*index) {
                    self.allocate(hint);
                }
            }
            Legacy(ModelEvent::Text(text)) if hint.is_some() || !text.is_empty() => {
                self.observe_legacy(LegacyBlock::Text, hint);
            }
            Legacy(ModelEvent::Reasoning(text)) if hint.is_some() || !text.is_empty() => {
                self.observe_legacy(LegacyBlock::Reasoning, hint);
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

    pub(super) fn observe_legacy_start(&mut self, hint: u64) {
        self.legacy_hints.entry(hint).or_default().reserved_by_start = true;
        self.allocate(Some(hint));
    }

    fn observe_legacy(&mut self, kind: LegacyBlock, hint: Option<u64>) {
        if let Some(hint) = hint {
            self.legacy = None;
            let previous = self.legacy_hints.entry(hint).or_default();
            let reserved = std::mem::take(&mut previous.reserved_by_start);
            let seen_kind = match kind {
                LegacyBlock::Text => &mut previous.text,
                LegacyBlock::Reasoning => &mut previous.reasoning,
            };
            if !std::mem::replace(seen_kind, true) && !reserved {
                self.allocate(Some(hint));
            }
        } else if self.legacy != Some(kind) {
            self.allocate(None);
            self.legacy = Some(kind);
        }
    }

    fn allocate(&mut self, hint: Option<u64>) -> u64 {
        let occupied =
            |index| index < self.occupied_prefix || self.occupied_sparse.contains(&index);
        let mut index = hint.filter(|&index| !occupied(index)).unwrap_or(self.next);
        while occupied(index) {
            index = index.wrapping_add(1).max(self.occupied_prefix);
        }
        // Store sparse positions only. Contiguous positions (including long
        // runs of unindexed fragments) require just the prefix counter.
        self.occupied_sparse.insert(index);
        while self.occupied_prefix < u64::MAX && self.occupied_sparse.remove(&self.occupied_prefix)
        {
            self.occupied_prefix += 1;
        }
        self.next = self.next.max(index.saturating_add(1));
        self.legacy = None;
        index
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tools_cannot_reuse_text_or_reasoning_positions() {
        let mut order = ContentOrder::default();
        order.observe(&EnrichedModelEvent::TextStart { index: 20 }, None);
        order.observe(&EnrichedModelEvent::ReasoningStart { index: 7 }, None);
        assert_eq!(order.tool(42, Some(1)), 2);
        assert_eq!(order.tool(42, Some(2)), 2);
        assert_eq!(order.tool(3, Some(0)), 3);
        assert_eq!(order.tool(4, None), 4);
    }

    #[test]
    fn adjacent_indexed_blocks_reserve_positions_without_recounting_deltas() {
        let mut order = ContentOrder::default();
        order.observe(&EnrichedModelEvent::TextStart { index: 5 }, Some(0));
        order.observe(&EnrichedModelEvent::TextStart { index: 6 }, None);
        order.observe_legacy_start(2);
        order.observe(
            &EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into())),
            Some(2),
        );
        order.observe(
            &EnrichedModelEvent::TextDelta {
                index: 5,
                delta: "late".into(),
            },
            Some(3),
        );

        assert_eq!(order.tool(7, Some(1)), 3);
        assert_eq!(order.tool(42, Some(2)), 4);
        assert_eq!(order.tool(7, Some(5)), 3);
        assert_eq!(order.tool(9, Some(5)), 5);
    }

    #[test]
    fn distinct_legacy_kinds_with_the_same_hint_reserve_distinct_positions() {
        let mut order = ContentOrder::default();
        order.observe(
            &EnrichedModelEvent::Legacy(ModelEvent::Text("first".into())),
            Some(0),
        );
        order.observe(
            &EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into())),
            Some(0),
        );
        order.observe(
            &EnrichedModelEvent::Legacy(ModelEvent::Text("more".into())),
            Some(0),
        );
        assert_eq!(order.tool(7, Some(1)), 2);
    }

    #[test]
    fn mixed_hints_keep_tool_positions_unique_and_stable() {
        for (inputs, positions) in [
            (
                [(7, None), (42, Some(0)), (7, Some(2)), (42, None)],
                [0, 1, 0, 1],
            ),
            (
                [(42, Some(0)), (7, None), (42, Some(1)), (7, Some(0))],
                [0, 1, 0, 1],
            ),
            (
                [(42, Some(3)), (7, Some(0)), (9, None), (5, Some(3))],
                [3, 0, 4, 5],
            ),
            (
                [(42, Some(u64::MAX)), (7, None), (9, None), (42, None)],
                [u64::MAX, 0, 1, u64::MAX],
            ),
        ] {
            let mut order = ContentOrder::default();
            assert_eq!(
                inputs.map(|(index, hint)| order.tool(index, hint)),
                positions
            );
        }
    }
}
