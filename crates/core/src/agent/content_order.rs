use crate::{EnrichedModelEvent, ModelEvent};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(super) const MAX_INDEXED_ITEMS: usize = 256;

/// Positions in the assistant content array are assigned when a block appears,
/// independently of the provider's stream index or completion order.
#[derive(Default)]
pub(super) struct ContentOrder {
    next: u64,
    legacy: Option<LegacyRun>,
    pending_start: Option<u64>,
    text: HashSet<u64>,
    reasoning: HashSet<u64>,
    tools: HashMap<u64, u64>,
    legacy_hints: HashMap<u64, LegacyHint>,
    recent_legacy_hint: Option<(u64, LegacyHint)>,
    hinted_blocks: usize,
    occupied: BTreeMap<u64, u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LegacyBlock {
    Text,
    Reasoning,
}

#[derive(Clone, Copy)]
struct LegacyRun {
    kind: LegacyBlock,
    hinted: bool,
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
        self.legacy_hint(hint).reserved_by_start = true;
        self.allocate_hinted(hint);
        self.pending_start = Some(hint);
    }

    fn observe_legacy(&mut self, kind: LegacyBlock, hint: Option<u64>) {
        let pending = self.pending_start.take();
        let adjacent = self.legacy.filter(|run| run.kind == kind);
        if let Some(hint) = hint.or(pending) {
            let previous = self.legacy_hint(hint);
            let reserved = std::mem::take(&mut previous.reserved_by_start);
            let seen_kind = match kind {
                LegacyBlock::Text => &mut previous.text,
                LegacyBlock::Reasoning => &mut previous.reasoning,
            };
            let seen = std::mem::replace(seen_kind, true);
            // A late hint identifies the open run rather than opening another
            // block. A different explicit hint still splits adjacent runs.
            if !seen && !reserved && adjacent.is_none_or(|run| run.hinted) {
                self.allocate_hinted(hint);
            }
            self.legacy = Some(LegacyRun { kind, hinted: true });
        } else if adjacent.is_none() {
            self.allocate(None);
            self.legacy = Some(LegacyRun {
                kind,
                hinted: false,
            });
        }
    }

    fn legacy_hint(&mut self, hint: u64) -> &mut LegacyHint {
        if self.legacy_hints.len() < MAX_INDEXED_ITEMS || self.legacy_hints.contains_key(&hint) {
            return self.legacy_hints.entry(hint).or_default();
        }
        // Retain the current overflow block so its start and fragments still
        // coalesce. Revisiting an older overflow hint can open a new block.
        let recent = self
            .recent_legacy_hint
            .get_or_insert_with(|| (hint, LegacyHint::default()));
        if recent.0 != hint {
            *recent = (hint, LegacyHint::default());
        }
        &mut recent.1
    }

    fn allocate_hinted(&mut self, hint: u64) {
        // After the tracking budget, sequential allocation keeps normal
        // provider positions exact and does not create more sparse ranges.
        let hint = (self.hinted_blocks < MAX_INDEXED_ITEMS).then(|| {
            self.hinted_blocks += 1;
            hint
        });
        self.allocate(hint);
    }

    fn allocate(&mut self, hint: Option<u64>) -> u64 {
        let occupied_end = |index| {
            self.occupied
                .range(..=index)
                .next_back()
                .and_then(|(_, &end)| (end >= index).then_some(end))
        };
        let mut index = hint
            .filter(|&index| occupied_end(index).is_none())
            .unwrap_or(self.next);
        while let Some(end) = occupied_end(index) {
            index = end.wrapping_add(1);
        }

        // Coalesce runs even after a distant hint leaves a hole. The number
        // of occupied ranges then scales with gaps rather than fragment count.
        let mut first = index;
        if let Some((&start, &end)) = self.occupied.range(..index).next_back()
            && end.checked_add(1) == Some(index)
        {
            self.occupied.remove(&start);
            first = start;
        }
        let last = index
            .checked_add(1)
            .and_then(|next| self.occupied.remove(&next))
            .unwrap_or(index);
        self.occupied.insert(first, last);
        self.next = self.next.max(index.saturating_add(1));
        self.legacy = None;
        self.pending_start = None;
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
    fn adjacent_legacy_fragments_share_a_block_when_either_hint_is_missing() {
        for hints in [[None, Some(0)], [Some(0), None]] {
            let mut order = ContentOrder::default();
            for (text, hint) in ["first", "second"].into_iter().zip(hints) {
                order.observe(
                    &EnrichedModelEvent::Legacy(ModelEvent::Text(text.into())),
                    hint,
                );
            }
            assert_eq!(order.tool(7, None), 1);
        }
    }

    #[test]
    fn overflow_legacy_hints_keep_sequential_positions_and_bounded_state() {
        let mut order = ContentOrder::default();
        let text = EnrichedModelEvent::Legacy(ModelEvent::Text(String::new()));
        let limit = MAX_INDEXED_ITEMS as u64;
        for hint in 0..limit {
            order.observe(&text, Some(hint));
        }
        assert_eq!(order.tool(7, Some(limit)), limit);

        for hint in limit + 1..limit + 1025 {
            order.observe_legacy_start(hint);
            order.observe(&text, Some(hint));
            order.observe(&text, Some(hint));
        }
        assert_eq!(order.tool(9, None), limit + 1025);
        assert_eq!(order.tool(7, None), limit);
        assert_eq!(order.legacy_hints.len(), MAX_INDEXED_ITEMS);
        assert_eq!(order.occupied.len(), 1);
    }

    #[test]
    fn overflow_sparse_hints_and_repeated_start_markers_cannot_grow_ranges() {
        let mut order = ContentOrder::default();
        for index in 0..1024 {
            order.observe_legacy_start(index * 10);
            order.observe_legacy_start(index * 10);
        }
        assert_eq!(order.hinted_blocks, MAX_INDEXED_ITEMS);
        assert_eq!(order.legacy_hints.len(), MAX_INDEXED_ITEMS);
        assert!(order.occupied.len() <= MAX_INDEXED_ITEMS + 1);
    }

    #[test]
    fn a_sparse_hint_does_not_make_sequential_legacy_allocations_sparse() {
        let mut order = ContentOrder::default();
        let text = EnrichedModelEvent::Legacy(ModelEvent::Text("text".into()));
        let reasoning = EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into()));
        order.observe(&text, None);
        assert_eq!(order.tool(7, Some(1_000_000)), 1_000_000);
        for _ in 0..1024 {
            order.observe(&text, None);
            order.observe(&reasoning, None);
        }
        assert_eq!(order.occupied.len(), 2);
        assert_eq!(order.tool(9, None), 1_002_049);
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
