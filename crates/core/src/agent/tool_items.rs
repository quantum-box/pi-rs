use crate::{ToolCall, ToolCallDelta};
use std::collections::BTreeMap;

const MAX_ITEMS: usize = 256;
const MAX_FINAL_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct ToolItems {
    items: BTreeMap<u64, Item>,
    final_bytes: usize,
}

struct Item {
    id: String,
    closed: bool,
}

#[derive(Clone, Copy)]
enum ExactMatch {
    Closed,
    Unique(u64),
    Tied,
    Missing,
}

impl ToolItems {
    pub(super) fn observe(&mut self, delta: &ToolCallDelta) -> Option<bool> {
        if let Some(item) = self.items.get_mut(&delta.index) {
            if item.closed {
                return None;
            }
            item.id.push_str(&delta.id);
            return Some(false);
        }
        if self.items.len() >= MAX_ITEMS {
            return None;
        }
        self.items.insert(
            delta.index,
            Item {
                id: delta.id.clone(),
                closed: false,
            },
        );
        Some(true)
    }

    pub(super) fn close(&mut self, index: u64, call: &ToolCall) -> bool {
        let Some(item) = self.items.get_mut(&index) else {
            return false;
        };
        if item.closed || !call.id.starts_with(&item.id) {
            return false;
        }
        item.id.clone_from(&call.id);
        item.closed = true;
        self.include(call)
    }

    pub(super) fn finish<'a>(
        &'a mut self,
        calls: impl Iterator<Item = &'a ToolCall> + Clone + 'a,
        index_in_use: impl Fn(u64) -> bool + 'a,
    ) -> impl Iterator<Item = (u64, &'a ToolCall, bool)> + 'a {
        let exact: BTreeMap<_, _> = calls
            .clone()
            .map(|call| {
                let mut slots = self.items.iter().filter(|(_, item)| item.id == call.id);
                let resolution = match slots.next() {
                    None => ExactMatch::Missing,
                    Some((_, item))
                        if item.closed || slots.clone().any(|(_, item)| item.closed) =>
                    {
                        ExactMatch::Closed
                    }
                    Some((&index, _)) if slots.next().is_none() => ExactMatch::Unique(index),
                    Some(_) => ExactMatch::Tied,
                };
                (call.id.as_str(), resolution)
            })
            .collect();
        let late_identities = self.match_provisional_calls(&exact);
        let mut next_index = 0;
        calls.filter_map(move |call| {
            match exact[call.id.as_str()] {
                ExactMatch::Closed => return None,
                ExactMatch::Unique(index) => {
                    return self.include(call).then_some((index, call, false));
                }
                ExactMatch::Tied | ExactMatch::Missing => {}
            }
            if let Some(&index) = late_identities.get(call.id.as_str()) {
                return self.include(call).then_some((index, call, false));
            }
            if !self.include(call) {
                return None;
            }
            while self.items.contains_key(&next_index) || index_in_use(next_index) {
                next_index += 1;
            }
            let index = next_index;
            next_index += 1;
            Some((index, call, true))
        })
    }

    fn match_provisional_calls<'a>(
        &self,
        exact: &BTreeMap<&'a str, ExactMatch>,
    ) -> BTreeMap<&'a str, u64> {
        // Reserve only a uniquely identified slot. A tied exact call can use
        // any of its exact slots, leaving the other slots available to prefixes.
        let slots: Vec<_> = self.items.iter()
            .filter(|(index, item)| {
                !item.closed && !matches!(exact.get(item.id.as_str()), Some(ExactMatch::Unique(reserved)) if reserved == *index)
            })
            .collect();
        let mut unmatched: Vec<_> = exact
            .iter()
            .filter_map(|(&id, resolution)| match resolution {
                ExactMatch::Tied => Some((id, true)),
                ExactMatch::Missing => Some((id, false)),
                _ => None,
            })
            .collect();
        // Start with tied exact calls so extending the matching preserves them.
        unmatched.sort_by_key(|&(_, tied)| !tied);
        let candidates: Vec<Vec<usize>> = unmatched
            .iter()
            .map(|&(id, tied)| {
                slots
                    .iter()
                    .enumerate()
                    .filter_map(|(slot, (_, item))| {
                        let compatible = if tied {
                            id == item.id
                        } else {
                            id.starts_with(&item.id)
                        };
                        compatible.then_some(slot)
                    })
                    .collect()
            })
            .collect();

        let mut matching = vec![None; slots.len()];
        for call in 0..candidates.len() {
            augment(
                call,
                &candidates,
                &mut matching,
                &mut vec![false; slots.len()],
                None,
            );
        }

        // Removing a pair from a maximum matching leaves one fewer match.
        // If any unmatched call can find an augmenting path without that pair,
        // an equally good assignment exists and the pair must not be used.
        let mut matched = vec![false; candidates.len()];
        for &call in matching.iter().flatten() {
            matched[call] = true;
        }
        matching
            .iter()
            .enumerate()
            .filter_map(|(slot, call)| {
                let call = (*call)?;
                let mut alternative = matching.clone();
                alternative[slot] = None;
                let replaceable = (0..candidates.len()).any(|other| {
                    (other == call || (!matched[other] && !unmatched[call].1))
                        && augment(
                            other,
                            &candidates,
                            &mut alternative,
                            &mut vec![false; slots.len()],
                            Some((call, slot)),
                        )
                });
                (!replaceable).then_some((unmatched[call].0, *slots[slot].0))
            })
            .collect()
    }

    fn include(&mut self, call: &ToolCall) -> bool {
        self.final_bytes = self
            .final_bytes
            .saturating_add(call.id.len())
            .saturating_add(call.name.len())
            .saturating_add(call.arguments.len());
        self.final_bytes <= MAX_FINAL_BYTES
    }
}

/// Find one more match by reassigning occupied slots along the search path.
fn augment(
    call: usize,
    candidates: &[Vec<usize>],
    matching: &mut [Option<usize>],
    visited: &mut [bool],
    excluded: Option<(usize, usize)>,
) -> bool {
    for &slot in &candidates[call] {
        if visited[slot] || excluded == Some((call, slot)) {
            continue;
        }
        visited[slot] = true;
        if matching[slot]
            .is_none_or(|other| augment(other, candidates, matching, visited, excluded))
        {
            matching[slot] = Some(call);
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items(prefixes: impl IntoIterator<Item = (u64, &'static str)>) -> ToolItems {
        let mut items = ToolItems::default();
        for (index, prefix) in prefixes {
            items
                .observe(&ToolCallDelta {
                    index,
                    id: prefix.into(),
                    name: "tool".into(),
                    arguments: String::new(),
                })
                .expect("fixture block");
        }
        items
    }

    fn call(id: impl Into<String>) -> ToolCall {
        ToolCall {
            id: id.into(),
            name: "tool".into(),
            arguments: "{}".into(),
        }
    }

    #[test]
    fn tied_exact_slots_remain_candidates_for_other_calls() {
        for ids in [["a", "ab"], ["ab", "a"]] {
            let mut items = items([(1000, "a"), (1001, "a"), (1002, "")]);
            let calls = ids.map(call);
            let events: Vec<_> = items.finish(calls.iter(), |_| false).collect();
            assert_eq!(events, [(0, &calls[0], true), (1, &calls[1], true)]);
        }
    }

    #[test]
    fn a_tied_exact_match_can_force_a_different_call_to_close() {
        let mut items = items([(1000, "a"), (1001, "a"), (1002, "")]);
        let calls = ["ab", "z", "a"].map(call);
        let events: Vec<_> = items.finish(calls.iter(), |_| false).collect();
        assert_eq!(
            events,
            [
                (0, &calls[0], true),
                (1002, &calls[1], false),
                (1, &calls[2], true)
            ]
        );
    }

    #[test]
    fn dense_prefix_matching_at_stream_limits_keeps_ambiguous_slots_open() {
        let mut items = items((1000..1000 + MAX_ITEMS as u64).map(|index| (index, "a")));
        let calls: Vec<_> = std::iter::once(call("a"))
            .chain((1..64).map(|suffix| call(format!("a{suffix}"))))
            .collect();
        let events: Vec<_> = items.finish(calls.iter(), |_| false).collect();
        assert_eq!(events.len(), 64);
        assert!(
            events
                .into_iter()
                .enumerate()
                .all(|(expected, (index, _, start))| index == expected as u64 && start)
        );
    }
}
