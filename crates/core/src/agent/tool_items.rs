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
        let late_identities = self.match_provisional_calls(calls.clone());
        let mut next_index = 0;
        calls.filter_map(move |call| {
            let mut exact = self.items.iter().filter(|(_, item)| item.id == call.id);
            if let Some((&index, item)) = exact.next() {
                if item.closed {
                    return None;
                }
                match exact.next() {
                    None => return self.include(call).then_some((index, call, false)),
                    Some((_, item)) if item.closed || exact.any(|(_, item)| item.closed) => {
                        return None;
                    }
                    _ => {}
                }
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
        calls: impl Iterator<Item = &'a ToolCall> + Clone,
    ) -> BTreeMap<&'a str, u64> {
        // Reserve exact IDs before considering provisional prefixes.
        let slots: Vec<_> = self
            .items
            .iter()
            .filter(|(_, item)| !item.closed && !calls.clone().any(|call| call.id == item.id))
            .collect();
        let unmatched: Vec<_> = calls
            .filter(|call| !self.items.values().any(|item| item.id == call.id))
            .collect();
        let candidates: Vec<Vec<usize>> = unmatched
            .iter()
            .map(|call| {
                slots
                    .iter()
                    .enumerate()
                    .filter_map(|(slot, (_, item))| call.id.starts_with(&item.id).then_some(slot))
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
                    (other == call || !matched[other])
                        && augment(
                            other,
                            &candidates,
                            &mut alternative,
                            &mut vec![false; slots.len()],
                            Some((call, slot)),
                        )
                });
                (!replaceable).then_some((unmatched[call].id.as_str(), *slots[slot].0))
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
