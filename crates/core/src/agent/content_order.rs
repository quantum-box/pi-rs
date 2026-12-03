use crate::{EnrichedModelEvent, Error, ModelEvent, Result};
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
    pub(super) fn observe(&mut self, event: &EnrichedModelEvent, hint: Option<u64>) -> Result<()> {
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
                self.observe_legacy(LegacyBlock::Text, hint)?;
            }
            Legacy(ModelEvent::Reasoning(text)) if hint.is_some() || !text.is_empty() => {
                self.observe_legacy(LegacyBlock::Reasoning, hint)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn tool(&mut self, provider_index: u64, hint: Option<u64>) -> u64 {
        if let Some(&index) = self.tools.get(&provider_index) {
            return index;
        }
        let index = self.allocate(hint);
        self.tools.insert(provider_index, index);
        index
    }

    pub(super) fn observe_legacy_start(&mut self, hint: u64) -> Result<()> {
        self.legacy_hint(hint)?.reserved_by_start = true;
        self.allocate_hinted(hint)?;
        self.pending_start = Some(hint);
        Ok(())
    }

    fn observe_legacy(&mut self, kind: LegacyBlock, hint: Option<u64>) -> Result<()> {
        let pending = self.pending_start.take();
        let adjacent = self.legacy.filter(|run| run.kind == kind);
        if let Some(hint) = hint.or(pending) {
            let previous = self.legacy_hint(hint)?;
            let reserved = std::mem::take(&mut previous.reserved_by_start);
            let seen_kind = match kind {
                LegacyBlock::Text => &mut previous.text,
                LegacyBlock::Reasoning => &mut previous.reasoning,
            };
            let seen = std::mem::replace(seen_kind, true);
            // A late hint identifies the open run rather than opening another
            // block. A different explicit hint still splits adjacent runs.
            if !seen && !reserved && adjacent.is_none_or(|run| run.hinted) {
                self.allocate_hinted(hint)?;
            }
            self.legacy = Some(LegacyRun { kind, hinted: true });
        } else if adjacent.is_none() {
            self.allocate(None);
            self.legacy = Some(LegacyRun {
                kind,
                hinted: false,
            });
        }
        Ok(())
    }

    fn legacy_hint(&mut self, hint: u64) -> Result<&mut LegacyHint> {
        if self.legacy_hints.len() >= MAX_INDEXED_ITEMS && !self.legacy_hints.contains_key(&hint) {
            return Err(Error::Model(
                "too many hinted assistant content blocks".into(),
            ));
        }
        Ok(self.legacy_hints.entry(hint).or_default())
    }

    fn allocate_hinted(&mut self, hint: u64) -> Result<()> {
        if self.hinted_blocks >= MAX_INDEXED_ITEMS {
            return Err(Error::Model(
                "too many hinted assistant content blocks".into(),
            ));
        }
        self.hinted_blocks += 1;
        self.allocate(Some(hint));
        Ok(())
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
        order
            .observe(&EnrichedModelEvent::TextStart { index: 20 }, None)
            .unwrap();
        order
            .observe(&EnrichedModelEvent::ReasoningStart { index: 7 }, None)
            .unwrap();
        assert_eq!(order.tool(42, Some(1)), 2);
        assert_eq!(order.tool(42, Some(2)), 2);
        assert_eq!(order.tool(3, Some(0)), 3);
        assert_eq!(order.tool(4, None), 4);
    }

    #[test]
    fn adjacent_indexed_blocks_reserve_positions_without_recounting_deltas() {
        let mut order = ContentOrder::default();
        order
            .observe(&EnrichedModelEvent::TextStart { index: 5 }, Some(0))
            .unwrap();
        order
            .observe(&EnrichedModelEvent::TextStart { index: 6 }, None)
            .unwrap();
        order.observe_legacy_start(2).unwrap();
        order
            .observe(
                &EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into())),
                Some(2),
            )
            .unwrap();
        order
            .observe(
                &EnrichedModelEvent::TextDelta {
                    index: 5,
                    delta: "late".into(),
                },
                Some(3),
            )
            .unwrap();

        assert_eq!(order.tool(7, Some(1)), 3);
        assert_eq!(order.tool(42, Some(2)), 4);
        assert_eq!(order.tool(7, Some(5)), 3);
        assert_eq!(order.tool(9, Some(5)), 5);
    }

    #[test]
    fn distinct_legacy_kinds_with_the_same_hint_reserve_distinct_positions() {
        let mut order = ContentOrder::default();
        order
            .observe(
                &EnrichedModelEvent::Legacy(ModelEvent::Text("first".into())),
                Some(0),
            )
            .unwrap();
        order
            .observe(
                &EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into())),
                Some(0),
            )
            .unwrap();
        order
            .observe(
                &EnrichedModelEvent::Legacy(ModelEvent::Text("more".into())),
                Some(0),
            )
            .unwrap();
        assert_eq!(order.tool(7, Some(1)), 2);
    }

    #[test]
    fn adjacent_legacy_fragments_share_a_block_when_either_hint_is_missing() {
        for hints in [[None, Some(0)], [Some(0), None]] {
            let mut order = ContentOrder::default();
            for (text, hint) in ["first", "second"].into_iter().zip(hints) {
                order
                    .observe(
                        &EnrichedModelEvent::Legacy(ModelEvent::Text(text.into())),
                        hint,
                    )
                    .unwrap();
            }
            assert_eq!(order.tool(7, None), 1);
        }
    }

    #[test]
    fn empty_hinted_text_cannot_grow_tracking_past_the_indexed_limit() {
        let mut order = ContentOrder::default();
        let event = EnrichedModelEvent::Legacy(ModelEvent::Text(String::new()));
        for hint in 0..MAX_INDEXED_ITEMS as u64 {
            order.observe(&event, Some(hint)).unwrap();
        }
        assert!(matches!(
            order.observe(&event, Some(MAX_INDEXED_ITEMS as u64)),
            Err(Error::Model(_))
        ));
        assert_eq!(order.legacy_hints.len(), MAX_INDEXED_ITEMS);
        order.observe(&event, Some(0)).unwrap();
    }

    #[test]
    fn repeated_start_markers_are_also_bounded() {
        let mut order = ContentOrder::default();
        for _ in 0..MAX_INDEXED_ITEMS {
            order.observe_legacy_start(0).unwrap();
        }
        assert!(matches!(
            order.observe_legacy_start(0),
            Err(Error::Model(_))
        ));
        assert_eq!(order.legacy_hints.len(), 1);
        assert_eq!(order.occupied.len(), 1);
    }

    #[test]
    fn a_sparse_hint_does_not_make_sequential_legacy_allocations_sparse() {
        let mut order = ContentOrder::default();
        let text = EnrichedModelEvent::Legacy(ModelEvent::Text("text".into()));
        let reasoning = EnrichedModelEvent::Legacy(ModelEvent::Reasoning("thought".into()));
        order.observe(&text, None).unwrap();
        assert_eq!(order.tool(7, Some(1_000_000)), 1_000_000);
        for _ in 0..1024 {
            order.observe(&text, None).unwrap();
            order.observe(&reasoning, None).unwrap();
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
