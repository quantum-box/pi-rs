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
        if item.closed || (!item.id.is_empty() && item.id != call.id) {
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
        // If completion resolves exactly one anonymous slot, preserve its
        // provider index without guessing among multiple unidentified calls.
        let mut anonymous = self.items.iter().filter(|(_, item)| item.id.is_empty());
        let mut unresolved = calls
            .clone()
            .filter(|call| !self.items.values().any(|item| item.id == call.id));
        let late_identity = match (anonymous.next(), unresolved.next()) {
            (Some((&index, _)), Some(call))
                if anonymous.next().is_none() && unresolved.next().is_none() =>
            {
                Some((index, call.id.as_str()))
            }
            _ => None,
        };
        let mut next_index = 0;
        calls.filter_map(move |call| {
            if let Some((&index, item)) = self.items.iter().find(|(_, item)| item.id == call.id) {
                return (!item.closed && self.include(call)).then_some((index, call, false));
            }
            if let Some((index, id)) = late_identity
                && call.id == id
            {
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

    fn include(&mut self, call: &ToolCall) -> bool {
        self.final_bytes = self
            .final_bytes
            .saturating_add(call.id.len())
            .saturating_add(call.name.len())
            .saturating_add(call.arguments.len());
        self.final_bytes <= MAX_FINAL_BYTES
    }
}
