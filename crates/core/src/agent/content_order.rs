use crate::{EnrichedModelEvent, ModelEvent};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(super) const MAX_INDEXED_ITEMS: usize = 256;
const MAX_LAYOUT_RANGES: usize = 1024;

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
    legacy_hints: Ranges<LegacyHint>,
    occupied: Ranges<()>,
    exhausted: bool,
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

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct LegacyHint {
    reserved_by_start: bool,
    text: bool,
    reasoning: bool,
}

impl ContentOrder {
    pub(super) fn observe(&mut self, event: &EnrichedModelEvent, hint: Option<u64>) {
        if self.exhausted {
            return;
        }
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

    pub(super) fn tool(&mut self, provider_index: u64, hint: Option<u64>) -> Option<u64> {
        if let Some(&index) = self.tools.get(&provider_index) {
            return Some(index);
        }
        if self.exhausted {
            return None;
        }
        let index = self.allocate(hint);
        // This position was determined from the complete layout. Keep it
        // available for subsequent updates even if this allocation fills it.
        self.tools.insert(provider_index, index);
        Some(index)
    }

    pub(super) fn observe_legacy_start(&mut self, hint: u64) {
        if self.exhausted {
            return;
        }
        let mut previous = self.legacy_hints.get(hint).copied().unwrap_or_default();
        previous.reserved_by_start = true;
        self.legacy_hints.set(hint, previous);
        self.allocate(Some(hint));
        self.pending_start = Some(hint);
    }

    fn observe_legacy(&mut self, kind: LegacyBlock, hint: Option<u64>) {
        let pending = self.pending_start.take();
        let adjacent = self.legacy.filter(|run| run.kind == kind);
        if let Some(hint) = hint.or(pending) {
            let mut previous = self.legacy_hints.get(hint).copied().unwrap_or_default();
            let reserved = std::mem::take(&mut previous.reserved_by_start);
            let seen_kind = match kind {
                LegacyBlock::Text => &mut previous.text,
                LegacyBlock::Reasoning => &mut previous.reasoning,
            };
            let seen = std::mem::replace(seen_kind, true);
            self.legacy_hints.set(hint, previous);
            // A late hint identifies the open run rather than opening another
            // block. A different explicit hint still splits adjacent runs.
            if !seen && !reserved && adjacent.is_none_or(|run| run.hinted) {
                self.allocate(Some(hint));
            }
            self.check_budget();
            self.legacy = Some(LegacyRun { kind, hinted: true });
        } else if adjacent.is_none() {
            self.allocate(None);
            self.legacy = Some(LegacyRun {
                kind,
                hinted: false,
            });
        }
    }

    fn allocate(&mut self, hint: Option<u64>) -> u64 {
        let mut index = hint
            .filter(|&index| self.occupied.get(index).is_none())
            .unwrap_or(self.next);
        while let Some((_, end, _)) = self.occupied.containing(index) {
            index = end.wrapping_add(1);
        }
        self.occupied.set(index, ());
        self.next = self.next.max(index.saturating_add(1));
        self.legacy = None;
        self.pending_start = None;
        self.check_budget();
        index
    }

    fn check_budget(&mut self) {
        if self.legacy_hints.0.len() > MAX_LAYOUT_RANGES
            || self.occupied.0.len() > MAX_LAYOUT_RANGES
        {
            self.exhausted = true;
            self.legacy_hints.0.clear();
            self.occupied.0.clear();
        }
    }
}

/// Disjoint inclusive runs of equal values. Contiguous provider indices
/// consume constant space even when earlier blocks receive late fragments.
#[derive(Default)]
struct Ranges<V>(BTreeMap<u64, (u64, V)>);

impl<V: Copy + Eq> Ranges<V> {
    fn containing(&self, index: u64) -> Option<(u64, u64, &V)> {
        let (&start, &(end, ref value)) = self.0.range(..=index).next_back()?;
        (index <= end).then_some((start, end, value))
    }

    fn get(&self, index: u64) -> Option<&V> {
        self.containing(index).map(|(_, _, value)| value)
    }

    fn set(&mut self, index: u64, value: V) {
        if let Some((start, end, &old)) = self.containing(index) {
            if old == value {
                return;
            }
            self.0.remove(&start);
            if start < index {
                self.0.insert(start, (index - 1, old));
            }
            if index < end {
                self.0.insert(index + 1, (end, old));
            }
        }
        let mut first = index;
        let mut last = index;
        if let Some((&start, &(end, left))) = self.0.range(..index).next_back()
            && end.checked_add(1) == Some(index)
            && left == value
        {
            first = start;
            self.0.remove(&start);
        }
        if let Some(next) = index.checked_add(1)
            && let Some(&(end, right)) = self.0.get(&next)
            && right == value
        {
            last = end;
            self.0.remove(&next);
        }
        self.0.insert(first, (last, value));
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
        assert_eq!(order.tool(42, Some(1)), Some(2));
        assert_eq!(order.tool(42, Some(2)), Some(2));
        assert_eq!(order.tool(3, Some(0)), Some(3));
        assert_eq!(order.tool(4, None), Some(4));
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

        assert_eq!(order.tool(7, Some(1)), Some(3));
        assert_eq!(order.tool(42, Some(2)), Some(4));
        assert_eq!(order.tool(7, Some(5)), Some(3));
        assert_eq!(order.tool(9, Some(5)), Some(5));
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
        assert_eq!(order.tool(7, Some(1)), Some(2));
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
            assert_eq!(order.tool(7, None), Some(1));
        }
    }

    #[test]
    fn explicit_starts_reserve_distinct_positions_when_hints_collide() {
        let mut order = ContentOrder::default();
        order.observe_legacy_start(0);
        order.observe_legacy_start(0);
        assert_eq!(order.tool(7, None), Some(2));
    }

    #[test]
    fn contiguous_hints_and_late_fragments_keep_exact_positions() {
        let mut order = ContentOrder::default();
        let text = EnrichedModelEvent::Legacy(ModelEvent::Text(String::new()));
        for hint in 0..10_000 {
            order.observe_legacy_start(hint);
        }
        for hint in [256, 0, 9_999, 256, 0] {
            order.observe(&text, Some(hint));
        }
        assert_eq!(order.tool(7, Some(10_000)), Some(10_000));
        assert_eq!(order.occupied.0.len(), 1);
        assert!(order.legacy_hints.0.len() <= 6);
    }

    #[test]
    fn fragmented_layout_stops_new_positions_but_keeps_published_positions() {
        let mut order = ContentOrder::default();
        assert_eq!(order.tool(7, None), Some(0));
        for index in 1..MAX_LAYOUT_RANGES as u64 {
            order.observe_legacy_start(index * 10);
        }
        assert_eq!(order.occupied.0.len(), MAX_LAYOUT_RANGES);
        order.observe_legacy_start(MAX_LAYOUT_RANGES as u64 * 10);
        assert!(order.exhausted);
        assert!(order.occupied.0.is_empty());
        assert!(order.legacy_hints.0.is_empty());
        assert_eq!(order.tool(7, None), Some(0));
        assert_eq!(order.tool(9, Some(1)), None);
    }

    #[test]
    fn a_sparse_hint_does_not_make_sequential_legacy_allocations_sparse() {
        let mut order = ContentOrder::default();
        let text = EnrichedModelEvent::Legacy(ModelEvent::Text("text".into()));
        let reasoning = EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into()));
        order.observe(&text, None);
        assert_eq!(order.tool(7, Some(1_000_000)), Some(1_000_000));
        for _ in 0..1024 {
            order.observe(&text, None);
            order.observe(&reasoning, None);
        }
        assert_eq!(order.occupied.0.len(), 2);
        assert_eq!(order.tool(9, None), Some(1_002_049));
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
                positions.map(Some)
            );
        }
    }
}
