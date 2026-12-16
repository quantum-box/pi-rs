//! A checked host transaction over one conversation and JSON documents.
//!
//! Changes are provisional until the enclosing `Harness::session_transaction`
//! commits. The callback is never replayed after a conflict.
use crate::{
    document::{
        Address, ConversationDocument, DefinedDocumentValue, Documents, Error, ForkPolicy,
        LatestConversationDocument, SessionDocument, StoredDocumentPolicy,
        session_current::CurrentDocuments,
    },
    runtime::{ApplicationWrite, Conversation, Submission},
    task_store::OwnedBatch,
};
use durable_store::{Check, Expected, Mutation, Store};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub(crate) struct SessionChild {
    pub parent: crate::task_store::StoredTask,
    pub staged_parent: bool,
    pub child: crate::task::Task,
    pub batch: OwnedBatch,
    pub creating: bool,
    key: Option<String>,
    result_id: Uuid,
}

#[cfg(test)]
impl SessionChild {
    pub(crate) fn test_intent(
        parent: crate::task_store::StoredTask,
        child: crate::task::Task,
    ) -> Self {
        Self {
            result_id: child.id(),
            parent,
            staged_parent: false,
            child,
            batch: OwnedBatch {
                checks: vec![],
                mutations: vec![],
            },
            creating: true,
            key: None,
        }
    }
}

type SessionParts = (
    Conversation,
    OwnedBatch,
    bool,
    Vec<crate::task::Task>,
    Vec<SessionChild>,
);

/// The candidate state of one host-initiated session transaction.
pub struct SessionTransaction<'a> {
    store: &'a Store,
    current_documents: CurrentDocuments<'a>,
    revision: u64,
    pub(crate) state: Conversation,
    pub(crate) table_written: bool,
    pub(crate) supports_context: bool,
    pub(crate) adapter: Option<std::sync::Arc<dyn crate::model::ProviderAdapter>>,
    pub(crate) image_profile_guard: Option<Option<crate::images::ModelImageProfile>>,
    pub(crate) task_image_admission: bool,
    pub(crate) after_reset: Option<Uuid>,
    pub(crate) entries_allowed: bool,
    reads: HashMap<Address, Option<Map<String, Value>>>,
    writes: HashMap<Address, Option<Map<String, Value>>>,
    drafts: HashSet<Address>,
    policy_reads: HashSet<Address>,
    policies: HashMap<Address, StoredDocumentPolicy>,
    task_reads: HashMap<Uuid, (Expected, Option<crate::task_store::StoredTask>)>,
    tasks: Vec<crate::task::Task>,
    signals: crate::document::HostTransaction<'a>,
    clock: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>,
    children: Vec<SessionChild>,
}

struct CheckedDocument {
    address: Address,
    policy: StoredDocumentPolicy,
    document: Option<Map<String, Value>>,
}

impl<'a> SessionTransaction<'a> {
    pub(crate) fn new(
        store: &'a Store,
        state: Conversation,
        after_reset: Option<Uuid>,
        entries_allowed: bool,
        supports_context: bool,
        adapter: Option<std::sync::Arc<dyn crate::model::ProviderAdapter>>,
        clock: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Result<Self, Error> {
        Ok(Self {
            store,
            current_documents: CurrentDocuments::new(store, state.id),
            revision: store.document_snapshot()?,
            state,
            table_written: false,
            supports_context,
            adapter,
            image_profile_guard: None,
            task_image_admission: false,
            after_reset,
            entries_allowed,
            reads: HashMap::new(),
            writes: HashMap::new(),
            drafts: HashSet::new(),
            policy_reads: HashSet::new(),
            policies: HashMap::new(),
            task_reads: HashMap::new(),
            tasks: Vec::new(),
            signals: crate::document::HostTransaction::new(store),
            clock,
            children: Vec::new(),
        })
    }

    fn check_table_read(&self) -> Result<(), Error> {
        if self.table_written {
            Err(Error::ReadAfterWrite)
        } else {
            Ok(())
        }
    }

    /// Read a committed submission in this transaction's conversation.
    pub fn submission(&self, id: Uuid) -> Result<Option<Submission>, Error> {
        self.check_table_read()?;
        Ok(self
            .state
            .submissions
            .iter()
            .find(|item| item.id == id)
            .cloned())
    }

    /// Read a committed input or continuation by its conversation-scoped request ID.
    pub fn submission_by_request(&self, request_id: &str) -> Result<Option<Submission>, Error> {
        self.check_table_read()?;
        Ok(self
            .state
            .submissions
            .iter()
            .find(|item| item.request_id.as_deref() == Some(request_id))
            .cloned())
    }

    /// Read a committed application write in this conversation.
    pub fn entry(&self, id: Uuid) -> Result<Option<ApplicationWrite>, Error> {
        self.check_table_read()?;
        Ok(self
            .state
            .application_writes
            .iter()
            .find(|item| item.id == id && item.placed && !item.withdrawn)
            .cloned())
    }

    /// Read a directly conversation-owned task and fence its observed version.
    /// Tasks owned by another scope are not exposed.
    pub fn task(&mut self, id: Uuid) -> Result<Option<crate::task_store::StoredTask>, Error> {
        self.check_table_read()?;
        if let Some((_, value)) = self.task_reads.get(&id) {
            return Ok(value.clone());
        }
        let boundary = self.store.put_version()?;
        let value = crate::task_store::TaskStore::new(self.store).load(id)?;
        let expected = value
            .as_ref()
            .map_or(Expected::MissingUnchangedSince(boundary), |task| {
                Expected::Version(task.version)
            });
        let visible = value.filter(|task| {
            task.task.owner() == &crate::task::TaskOwner::Conversation(self.state.id)
        });
        self.task_reads.insert(id, (expected, visible.clone()));
        Ok(visible)
    }

    /// Create a ready task directly owned by this conversation. The returned ID
    /// is provisional until the enclosing transaction commits.
    pub fn create_task(&mut self, task: crate::task::Task) -> Result<Uuid, Error> {
        if self.tasks.iter().any(|existing| existing.id() == task.id()) {
            return Err(Error::DuplicateTask);
        }
        if self
            .children
            .iter()
            .any(|item| item.creating && item.child.id() == task.id())
        {
            return Err(Error::DuplicateTask);
        }
        if task.id().is_nil()
            || task.owner() != &crate::task::TaskOwner::Conversation(self.state.id)
            || task.state() != &crate::task::TaskState::Ready
            || task.abort_requested()
            || task.kind().is_none()
        {
            return Err(Error::InvalidSessionAdmission(
                "invalid scoped task creation".into(),
            ));
        }
        // Task is deserializable by hosts. Reject forged attempt, wake or
        // internal adapter fields by comparing against a fresh task built
        // through its public constructors.
        let mut fresh = crate::task::Task::new(
            task.id(),
            task.owner().clone(),
            task.checkpoint().clone(),
            task.restart_limit(),
        )
        .map_err(|_| Error::InvalidSessionAdmission("invalid scoped task creation".into()))?;
        if let Some(kind) = task.kind() {
            fresh = fresh
                .registered_versioned(
                    kind.to_owned(),
                    task.replay_safe(),
                    task.definition_version(),
                    task.input().clone(),
                )
                .map_err(|_| {
                    Error::InvalidSessionAdmission("invalid scoped task creation".into())
                })?;
        }
        if task.is_background() {
            fresh = fresh.background().map_err(|_| {
                Error::InvalidSessionAdmission("invalid scoped task creation".into())
            })?;
        }
        if fresh != task {
            return Err(Error::InvalidSessionAdmission(
                "invalid scoped task creation".into(),
            ));
        }
        let id = task.id();
        self.tasks.push(task);
        self.table_written = true;
        Ok(id)
    }

    /// Read a document at the transaction's snapshot, including local writes.
    pub fn document(&mut self, address: &Address) -> Result<Option<Map<String, Value>>, Error> {
        if let Some(value) = self.writes.get(address) {
            return Ok(value.clone());
        }
        if let Some(value) = self.reads.get(address) {
            return Ok(value.clone());
        }
        let value = Documents::new(self.store)
            .get_at(address, self.revision)?
            .map(|doc| doc.value);
        self.reads.insert(address.clone(), value.clone());
        Ok(value)
    }

    /// Replace or create a JSON-object document. The original snapshot is fenced.
    pub fn put_document(
        &mut self,
        address: &Address,
        value: Map<String, Value>,
    ) -> Result<(), Error> {
        self.document(address)?;
        self.drafts.remove(address);
        self.writes.insert(address.clone(), Some(value));
        Ok(())
    }

    /// Borrow a mutable JSON document draft for this transaction. Repeated
    /// acquisitions return the staged value. A missing or staged-deleted
    /// document is initialized from `seed`.
    ///
    /// Changes are visible inside this transaction and commit with the other
    /// session changes. An unchanged existing draft creates no new document
    /// version, but its original read is still fenced.
    pub fn document_draft(
        &mut self,
        address: &Address,
        seed: Map<String, Value>,
    ) -> Result<&mut Map<String, Value>, Error> {
        if !self.writes.contains_key(address) {
            let current = self.document(address)?;
            self.writes.insert(address.clone(), current);
            self.drafts.insert(address.clone());
        }
        Ok(self
            .writes
            .get_mut(address)
            .expect("draft or explicit write staged")
            .get_or_insert(seed))
    }

    /// Edit a typed JSON-object document inside this transaction. The
    /// initializer runs only for a missing document. Existing values must
    /// round-trip through the type without losing stored fields.
    pub fn edit_document<T, R>(
        &mut self,
        address: &Address,
        initialize: impl FnOnce() -> T,
        edit: impl FnOnce(&mut T) -> Result<R, Error>,
    ) -> Result<R, Error>
    where
        T: serde::de::DeserializeOwned + serde::Serialize,
    {
        let original = self.document(address)?.map(Value::Object);
        let mut draft = match &original {
            Some(value) => {
                let draft: T = serde::Deserialize::deserialize(value)?;
                if serde_json::to_value(&draft)? != *value {
                    return Err(Error::InvalidDocument);
                }
                draft
            }
            None => initialize(),
        };
        let result = edit(&mut draft)?;
        let candidate = serde_json::to_value(draft)?;
        if original.as_ref() != Some(&candidate) {
            let Value::Object(value) = candidate else {
                return Err(Error::InvalidDocument);
            };
            self.put_document(address, value)?;
        }
        Ok(result)
    }

    /// Delete a document, retaining the original snapshot as a dependency.
    pub fn delete_document(&mut self, address: &Address) -> Result<(), Error> {
        self.document(address)?;
        self.drafts.remove(address);
        self.writes.insert(address.clone(), None);
        Ok(())
    }

    /// Read a current-only document shared by this conversation's session.
    pub fn read_session_document<T>(
        &mut self,
        definition: &SessionDocument<T>,
        key: &str,
    ) -> Result<Option<DefinedDocumentValue<T>>, Error>
    where
        T: serde::de::DeserializeOwned + serde::Serialize,
    {
        self.current_documents.read(definition.into(), key)
    }

    /// Create or edit a shared session document in this checked transaction.
    pub fn edit_session_document<T, R>(
        &mut self,
        definition: &SessionDocument<T>,
        key: &str,
        edit: impl FnOnce(&mut T) -> Result<R, Error>,
    ) -> Result<R, Error>
    where
        T: Clone + serde::de::DeserializeOwned + serde::Serialize,
    {
        self.current_documents.edit(definition.into(), key, edit)
    }

    /// Retire a shared session document. Recreating it gives it a new identity.
    pub fn retire_session_document<T: serde::Serialize>(
        &mut self,
        definition: &SessionDocument<T>,
        key: &str,
    ) -> Result<bool, Error> {
        self.current_documents.retire(definition.into(), key)
    }

    /// Upgrade a shared session document in place, preserving its incarnation.
    pub fn migrate_session_document<From, To>(
        &mut self,
        old: &SessionDocument<From>,
        new: &SessionDocument<To>,
        key: &str,
        migrate: impl FnOnce(From) -> Result<To, Error>,
    ) -> Result<(), Error>
    where
        From: serde::de::DeserializeOwned + serde::Serialize,
        To: serde::Serialize,
    {
        self.current_documents
            .migrate(old.into(), new.into(), key, migrate)
    }

    /// Read a latest-only document in this conversation.
    pub fn read_latest_document<T>(
        &mut self,
        definition: &LatestConversationDocument<T>,
        key: &str,
    ) -> Result<Option<DefinedDocumentValue<T>>, Error>
    where
        T: serde::de::DeserializeOwned + serde::Serialize,
    {
        self.current_documents.read(definition.into(), key)
    }

    /// Create or edit a latest-only document in this conversation.
    pub fn edit_latest_document<T, R>(
        &mut self,
        definition: &LatestConversationDocument<T>,
        key: &str,
        edit: impl FnOnce(&mut T) -> Result<R, Error>,
    ) -> Result<R, Error>
    where
        T: Clone + serde::de::DeserializeOwned + serde::Serialize,
    {
        self.current_documents.edit(definition.into(), key, edit)
    }

    /// Retire the current value, keeping only its definition.
    pub fn retire_latest_document<T: serde::Serialize>(
        &mut self,
        definition: &LatestConversationDocument<T>,
        key: &str,
    ) -> Result<bool, Error> {
        self.current_documents.retire(definition.into(), key)
    }

    /// Change the schema of a latest-only document without changing its fork policy.
    pub fn migrate_latest_document<From, To>(
        &mut self,
        old: &LatestConversationDocument<From>,
        new: &LatestConversationDocument<To>,
        key: &str,
        migrate: impl FnOnce(From) -> Result<To, Error>,
    ) -> Result<(), Error>
    where
        From: serde::de::DeserializeOwned + serde::Serialize,
        To: serde::Serialize,
    {
        self.current_documents
            .migrate(old.into(), new.into(), key, migrate)
    }

    /// Read a document by its definition in this conversation.
    pub fn defined_document<T>(
        &mut self,
        definition: &ConversationDocument<T>,
        key: &str,
    ) -> Result<Option<DefinedDocumentValue<T>>, Error>
    where
        T: serde::de::DeserializeOwned + serde::Serialize,
    {
        let CheckedDocument {
            policy, document, ..
        } = self.checked_document_definition(definition, key)?;
        let Some(value) = document else {
            return Ok(None);
        };
        let value = Value::Object(value);
        let typed: T = serde::Deserialize::deserialize(&value)?;
        if serde_json::to_value(&typed)? != value {
            return Err(Error::InvalidDocumentDefinition);
        }
        let incarnation = policy
            .definition
            .and_then(|binding| binding.incarnation)
            .ok_or(Error::InvalidDocumentDefinition)?;
        Ok(Some(DefinedDocumentValue {
            incarnation,
            value: typed,
        }))
    }

    /// Create, recreate or edit a document together with its schema and fork
    /// policy. A retired address receives a fresh identity on the next edit.
    pub fn edit_defined_document<T, R>(
        &mut self,
        definition: &ConversationDocument<T>,
        key: &str,
        edit: impl FnOnce(&mut T) -> Result<R, Error>,
    ) -> Result<R, Error>
    where
        T: Clone + serde::de::DeserializeOwned + serde::Serialize,
    {
        let CheckedDocument {
            address,
            mut policy,
            document,
        } = self.checked_document_definition(definition, key)?;
        let result = self.edit_document(&address, || definition.initial.clone(), edit)?;
        if document.is_none() {
            policy
                .definition
                .as_mut()
                .expect("validated definition")
                .incarnation = Some(Uuid::new_v4());
            self.policies.insert(address, policy);
        }
        Ok(result)
    }

    /// Retire this conversation's current incarnation, retaining its definition
    /// for future edits and historical forks.
    pub fn retire_defined_document<T: serde::Serialize>(
        &mut self,
        definition: &ConversationDocument<T>,
        key: &str,
    ) -> Result<bool, Error> {
        let CheckedDocument {
            address,
            mut policy,
            document,
        } = self.checked_document_definition(definition, key)?;
        if document.is_none() {
            return Ok(false);
        }
        self.delete_document(&address)?;
        policy
            .definition
            .as_mut()
            .expect("validated definition")
            .incarnation = None;
        self.policies.insert(address, policy);
        Ok(true)
    }

    /// Upgrade a bound definition in the same transaction as its value. A
    /// live value retains its incarnation. A retired address stays retired.
    pub fn migrate_defined_document<From, To>(
        &mut self,
        old: &ConversationDocument<From>,
        new: &ConversationDocument<To>,
        key: &str,
        migrate: impl FnOnce(From) -> Result<To, Error>,
    ) -> Result<(), Error>
    where
        From: serde::de::DeserializeOwned + serde::Serialize,
        To: serde::Serialize,
    {
        if old.kind != new.kind || old.version >= new.version {
            return Err(Error::InvalidDocumentDefinition);
        }
        let CheckedDocument {
            address,
            policy: current,
            document,
        } = self.checked_document_definition(old, key)?;
        if self.stored_document_policy(&address)?.definition.is_none() {
            return Err(Error::InvalidDocumentDefinition);
        }
        let mut replacement = new.binding()?;
        replacement
            .definition
            .as_mut()
            .expect("constructed definition")
            .incarnation = current.definition.and_then(|binding| binding.incarnation);
        if let Some(value) = document {
            let value = Value::Object(value);
            let typed: From = serde::Deserialize::deserialize(&value)?;
            if serde_json::to_value(&typed)? != value {
                return Err(Error::InvalidDocumentDefinition);
            }
            let Value::Object(value) = serde_json::to_value(migrate(typed)?)? else {
                return Err(Error::InvalidDocumentDefinition);
            };
            self.put_document(&address, value)?;
        }
        self.policies.insert(address, replacement);
        Ok(())
    }

    fn checked_document_definition<T: serde::Serialize>(
        &mut self,
        definition: &ConversationDocument<T>,
        key: &str,
    ) -> Result<CheckedDocument, Error> {
        let address = Address {
            scope: self.state.id.to_string(),
            name: definition.kind.clone(),
            key: key.to_owned(),
        };
        self.current_documents.guard_rewindable(&address)?;
        let expected = definition.binding()?;
        let stored = self.stored_document_policy(&address)?;
        let document = self.document(&address)?;
        let Some(binding) = &stored.definition else {
            if document.is_some() {
                return Err(Error::InvalidDocumentDefinition);
            }
            return Ok(CheckedDocument {
                address,
                policy: expected,
                document: None,
            });
        };
        let expected_binding = expected.definition.expect("constructed definition");
        if binding.schema != expected_binding.schema
            || binding.initial_digest != expected_binding.initial_digest
            || stored.policy != expected.policy
            || document.is_some() != binding.incarnation.is_some()
            || binding.incarnation.is_some_and(|id| id.is_nil())
        {
            return Err(Error::InvalidDocumentDefinition);
        }
        Ok(CheckedDocument {
            address,
            policy: stored,
            document,
        })
    }

    /// Read the fork policy at the transaction's snapshot or its staged replacement.
    /// An address without an explicit policy uses `ForkPolicy::Copy`.
    pub fn document_fork_policy(&mut self, address: &Address) -> Result<ForkPolicy, Error> {
        Ok(self.stored_document_policy(address)?.policy)
    }

    fn stored_document_policy(&mut self, address: &Address) -> Result<StoredDocumentPolicy, Error> {
        if let Some(policy) = self.policies.get(address) {
            return Ok(policy.clone());
        }
        let policy = match self
            .store
            .document_at(&address.policy_key()?, self.revision)?
        {
            Some(entry) => serde_json::from_slice(&entry.value)?,
            None => StoredDocumentPolicy {
                policy: ForkPolicy::Copy,
                definition: None,
            },
        };
        self.policy_reads.insert(address.clone());
        Ok(policy)
    }

    /// Stage the address's policy with the same commit as its draft or other
    /// session changes. The policy can be set before the document exists.
    pub fn set_document_fork_policy(
        &mut self,
        address: &Address,
        policy: ForkPolicy,
    ) -> Result<(), Error> {
        let mut stored = self.stored_document_policy(address)?;
        if stored.definition.is_some() && stored.policy != policy {
            return Err(Error::InvalidDocumentDefinition);
        }
        stored.policy = policy;
        self.policies.insert(address.clone(), stored);
        Ok(())
    }

    /// Stage a typed task signal before the first table write. The result is
    /// provisional until the enclosing session transaction commits.
    pub fn signal(
        &mut self,
        task_id: Uuid,
        token: &crate::task_store::SignalToken,
        key: &str,
        value: Value,
    ) -> Result<crate::task_store::SignalResult, Error> {
        if self.table_written {
            return Err(Error::ReadAfterWrite);
        }
        let boundary = self.store.put_version()?;
        let result = self
            .signals
            .signal_at(task_id, token, key, value, (self.clock)())?;
        if result == crate::task_store::SignalResult::NotFound {
            self.task_reads
                .entry(task_id)
                .or_insert((Expected::MissingUnchangedSince(boundary), None));
        }
        if self.signals.has_signal_mutations() {
            self.table_written = true;
        }
        Ok(result)
    }

    fn validate_child_parent(&self, parent: &crate::task_store::StoredTask) -> Result<(), Error> {
        if self.children.iter().any(|item| {
            !item.staged_parent
                && item.parent.task.id() == parent.task.id()
                && item.parent != *parent
        }) {
            return Err(Error::InvalidSessionAdmission(
                "inconsistent parent snapshot".into(),
            ));
        }
        if parent.task.state() != &crate::task::TaskState::Running
            || parent.task.abort_requested()
            || parent.task.attempt_id().is_none()
        {
            return Err(Error::InvalidSessionAdmission(
                "parent must be a live task attempt in this conversation".into(),
            ));
        }
        Ok(())
    }

    fn validate_child_candidate(
        parent: &crate::task_store::StoredTask,
        child: &crate::task::Task,
    ) -> Result<(), Error> {
        let invalid = || Error::InvalidSessionAdmission("invalid owned task candidate".into());
        let kind = child
            .kind()
            .filter(|kind| !kind.is_empty())
            .ok_or_else(invalid)?;
        if child.id().is_nil() || child.owner() != &crate::task::TaskOwner::Task(parent.task.id()) {
            return Err(invalid());
        }
        let fresh = crate::task::Task::new(
            child.id(),
            child.owner().clone(),
            child.checkpoint().clone(),
            child.restart_limit(),
        )
        .map_err(|_| invalid())?
        .registered_versioned(
            kind.to_owned(),
            child.replay_safe(),
            child.definition_version(),
            child.input().clone(),
        )
        .map_err(|_| invalid())?;
        if fresh != *child {
            return Err(invalid());
        }
        Ok(())
    }

    /// Stage an unkeyed child of an exact running task attempt.
    pub fn create_child_task(
        &mut self,
        parent: &crate::task_store::StoredTask,
        child: crate::task::Task,
    ) -> Result<Uuid, Error> {
        self.validate_child_parent(parent)?;
        Self::validate_child_candidate(parent, &child)?;
        if self
            .children
            .iter()
            .any(|item| item.creating && item.child.id() == child.id())
            || self.tasks.iter().any(|item| item.id() == child.id())
        {
            return Err(Error::DuplicateTask);
        }
        let batch = crate::keyed_child::prepare_unkeyed(self.store, parent, &child)
            .map_err(|e| Error::InvalidSessionAdmission(e.to_string()))?;
        let id = child.id();
        self.children.push(SessionChild {
            parent: parent.clone(),
            staged_parent: false,
            child,
            batch,
            creating: true,
            key: None,
            result_id: id,
        });
        self.table_written = true;
        Ok(id)
    }

    /// Stage or find a keyed generic child of an exact running task attempt.
    pub fn create_keyed_child(
        &mut self,
        parent: &crate::task_store::StoredTask,
        key: &str,
        child: crate::task::Task,
    ) -> Result<Uuid, Error> {
        Self::validate_child_candidate(parent, &child)?;
        if let Some(existing) = self.children.iter().find(|existing| {
            existing.parent.task.id() == parent.task.id() && existing.key.as_deref() == Some(key)
        }) {
            if !child.is_fresh_admission()
                || child.id().is_nil()
                || child.is_background()
                || child.id() == parent.task.id()
            {
                return Err(Error::InvalidSessionAdmission(
                    "invalid child candidate".into(),
                ));
            }
            let same = existing.key.as_deref() == Some(key)
                && existing.parent == *parent
                && existing.child.owner() == child.owner()
                && existing.child.kind() == child.kind()
                && existing.child.input() == child.input()
                && existing.child.replay_safe() == child.replay_safe()
                && existing.child.definition_version() == child.definition_version()
                && existing.child.checkpoint() == child.checkpoint()
                && existing.child.restart_limit() == child.restart_limit()
                && existing.child.is_task_tool() == child.is_task_tool();
            return if same {
                Ok(existing.result_id)
            } else {
                Err(Error::InvalidSessionAdmission(
                    "key already belongs to a different child identity".into(),
                ))
            };
        }
        self.validate_child_parent(parent)?;
        if self
            .children
            .iter()
            .any(|item| item.creating && item.child.id() == child.id())
            || self.tasks.iter().any(|item| item.id() == child.id())
        {
            return Err(Error::DuplicateTask);
        }
        let kind = child
            .kind()
            .ok_or_else(|| Error::InvalidSessionAdmission("missing task kind".into()))?;
        let prepared =
            crate::keyed_child::prepare(self.store, parent, key, kind, child.input(), &child)
                .map_err(|e| Error::InvalidSessionAdmission(e.to_string()))?;
        let id = prepared.child;
        let creating = !prepared.mutations.is_empty();
        self.children.push(SessionChild {
            parent: parent.clone(),
            staged_parent: false,
            child,
            batch: OwnedBatch {
                checks: prepared.checks,
                mutations: prepared.mutations,
            },
            creating,
            key: Some(key.to_owned()),
            result_id: id,
        });
        self.table_written |= creating;
        Ok(id)
    }

    /// Stage a child of a task created earlier in this transaction.
    pub fn create_child_of_staged_task(
        &mut self,
        parent_id: Uuid,
        child: crate::task::Task,
    ) -> Result<Uuid, Error> {
        self.create_staged_child(parent_id, None, child)
    }

    /// Stage or reuse a keyed child of a task created earlier in this transaction.
    pub fn create_keyed_child_of_staged_task(
        &mut self,
        parent_id: Uuid,
        key: &str,
        child: crate::task::Task,
    ) -> Result<Uuid, Error> {
        self.create_staged_child(parent_id, Some(key), child)
    }

    fn create_staged_child(
        &mut self,
        parent_id: Uuid,
        key: Option<&str>,
        child: crate::task::Task,
    ) -> Result<Uuid, Error> {
        let parent_task = self
            .tasks
            .iter()
            .find(|task| task.id() == parent_id)
            .or_else(|| {
                self.children
                    .iter()
                    .find(|item| item.creating && item.child.id() == parent_id)
                    .map(|item| &item.child)
            })
            .cloned()
            .ok_or_else(|| Error::InvalidSessionAdmission("parent is not a staged task".into()))?;
        let parent = crate::task_store::StoredTask {
            task: parent_task,
            version: 0,
        };
        Self::validate_child_candidate(&parent, &child)?;
        if child.id() == parent_id {
            return Err(Error::InvalidSessionAdmission(
                "child cannot own itself".into(),
            ));
        }
        if let Some(key) = key
            && let Some(existing) = self
                .children
                .iter()
                .find(|item| item.parent.task.id() == parent_id && item.key.as_deref() == Some(key))
        {
            let old = &existing.child;
            if old.owner() == child.owner()
                && old.kind() == child.kind()
                && old.input() == child.input()
                && old.replay_safe() == child.replay_safe()
                && old.definition_version() == child.definition_version()
                && old.checkpoint() == child.checkpoint()
                && old.restart_limit() == child.restart_limit()
                && old.is_task_tool() == child.is_task_tool()
            {
                return Ok(existing.result_id);
            }
            return Err(Error::InvalidSessionAdmission(
                "key already belongs to a different child identity".into(),
            ));
        }
        if self.tasks.iter().any(|item| item.id() == child.id())
            || self
                .children
                .iter()
                .any(|item| item.creating && item.child.id() == child.id())
        {
            return Err(Error::DuplicateTask);
        }
        let batch = if let Some(key) = key {
            crate::keyed_child::prepare_staged_parent(self.store, &parent.task, key, &child)
                .map_err(|e| Error::InvalidSessionAdmission(e.to_string()))?
        } else {
            OwnedBatch {
                checks: vec![],
                mutations: vec![],
            }
        };
        let id = child.id();
        self.children.push(SessionChild {
            parent,
            staged_parent: true,
            child,
            batch,
            creating: true,
            key: key.map(str::to_owned),
            result_id: id,
        });
        self.table_written = true;
        Ok(id)
    }

    /// Preview placed application writes, including entries staged in this transaction.
    pub fn entries(&self) -> Vec<ApplicationWrite> {
        self.state
            .application_writes
            .iter()
            .filter(|entry| entry.placed && !entry.withdrawn)
            .cloned()
            .collect()
    }

    /// Read placed application writes under the table read-before-write rule.
    pub fn checked_entries(&self) -> Result<Vec<ApplicationWrite>, Error> {
        self.check_table_read()?;
        Ok(self.entries())
    }

    /// Append a display-only application entry. The ID is provisional until commit.
    pub fn append_entry(&mut self, kind: &str, data: Option<Value>) -> Result<Uuid, Error> {
        if kind.is_empty() || kind.starts_with("pi.") {
            return Err(Error::InvalidSessionEntry);
        }
        if !self.entries_allowed {
            return Err(Error::SessionEntryBlocked);
        }
        let mut id = Uuid::new_v4();
        while self
            .state
            .application_writes
            .iter()
            .any(|entry| entry.id == id)
        {
            id = Uuid::new_v4();
        }
        self.state.application_writes.push(ApplicationWrite {
            id,
            request_id: None,
            kind: kind.into(),
            data,
            placed: true,
            withdrawn: false,
            after_reset: self.after_reset,
        });
        self.table_written = true;
        Ok(id)
    }

    pub(crate) fn image_profile_change_error(&self, message: &'static str) -> Error {
        if self.task_image_admission {
            Error::Store(durable_store::Error::Conflict {
                key: crate::runtime::Harness::key(self.state.id),
            })
        } else {
            Error::InvalidSessionAdmission(message.into())
        }
    }

    pub(crate) fn into_parts(mut self) -> Result<SessionParts, Error> {
        self.writes.retain(|address, candidate| {
            !self.drafts.contains(address) || self.reads.get(address) != Some(candidate)
        });
        for (address, value) in &self.writes {
            let stored;
            let policy = if let Some(policy) = self.policies.get(address) {
                policy
            } else if let Some(entry) = self
                .store
                .document_at(&address.policy_key()?, self.revision)?
            {
                stored = serde_json::from_slice::<StoredDocumentPolicy>(&entry.value)?;
                &stored
            } else {
                self.policy_reads.insert(address.clone());
                continue;
            };
            if let Some(binding) = &policy.definition
                && value.is_some() != binding.incarnation.is_some()
            {
                return Err(Error::InvalidDocumentDefinition);
            }
            self.policy_reads.insert(address.clone());
        }
        if let Some(profile) = self.image_profile_guard {
            let adapter = self
                .adapter
                .as_ref()
                .filter(|adapter| {
                    self.state.provider_adapter.as_deref() == Some(adapter.id())
                        && adapter.supports_durable_blocks()
                })
                .ok_or_else(|| {
                    self.image_profile_change_error("block adapter changed during transaction")
                })?;
            if adapter.image_profile(&self.state.config.model) != profile {
                return Err(self
                    .image_profile_change_error("model image profile changed during transaction"));
            }
        }
        let mut batch = OwnedBatch {
            checks: Vec::new(),
            mutations: Vec::new(),
        };
        for (id, (expected, _)) in &self.task_reads {
            batch.checks.push(Check {
                key: crate::task_store::key(*id),
                expected: expected.clone(),
            });
        }
        let mut created = self.tasks.clone();
        created.extend(
            self.children
                .iter()
                .filter(|child| child.creating)
                .map(|child| child.child.clone()),
        );
        if !created.is_empty() {
            let saves: Vec<_> = created
                .iter()
                .map(crate::task_store::Save::Create)
                .collect();
            let mut tasks = crate::task_store::TaskStore::new(self.store).prepare_save(&saves)?;
            for check in &mut tasks.checks {
                if let Some(existing) = batch.checks.iter().find(|old| old.key == check.key)
                    && check.expected == Expected::Missing
                    && matches!(existing.expected, Expected::MissingUnchangedSince(_))
                {
                    check.expected = existing.expected.clone();
                }
            }
            batch.checks.extend(tasks.checks);
            batch.mutations.extend(tasks.mutations);
        }
        for address in self.reads.keys() {
            let key = address.storage_key()?;
            batch.checks.push(Check {
                key: key.clone(),
                expected: Expected::DocumentUnchangedSince(self.revision),
            });
            if let Some(value) = self.writes.get(address) {
                batch.mutations.push(match value {
                    Some(value) => Mutation::Put {
                        key,
                        value: serde_json::to_vec(value)?,
                    },
                    None => Mutation::Delete { key },
                });
            }
        }
        for address in self.writes.keys().chain(self.policies.keys()) {
            self.current_documents.guard_rewindable(address)?;
        }
        let changed = self.table_written || !self.writes.is_empty() || !self.policies.is_empty();
        for address in self.policy_reads {
            let key = address.policy_key()?;
            batch.checks.push(Check {
                key: key.clone(),
                expected: Expected::DocumentUnchangedSince(self.revision),
            });
            if let Some(policy) = self.policies.get(&address) {
                batch.mutations.push(Mutation::Put {
                    key,
                    value: serde_json::to_vec(policy)?,
                });
            }
        }
        let changed = self.current_documents.append_to(&mut batch)? || changed;
        for child in &mut self.children {
            if child.creating {
                let parent_key = crate::task_store::key(child.parent.task.id());
                child.batch.checks.retain(|check| {
                    check.key == parent_key || check.key.starts_with(b"durable/keyed-child/")
                });
                child.batch.mutations.retain(|mutation| {
                    let key = match mutation {
                        Mutation::Put { key, .. } | Mutation::Delete { key } => key,
                    };
                    key == &parent_key || key.starts_with(b"durable/keyed-child/")
                });
            }
            crate::document::reconcile_task_checks(&mut batch, &mut child.batch);
            for check in &child.batch.checks {
                if let Some(old) = batch.checks.iter().find(|c| c.key == check.key) {
                    if old != check {
                        return Err(Error::InvalidBatch);
                    }
                } else {
                    batch.checks.push(check.clone());
                }
            }
            for mutation in &child.batch.mutations {
                let key = match mutation {
                    Mutation::Put { key, .. } | Mutation::Delete { key } => key,
                };
                if let Some(old) = batch.mutations.iter().find(|m| match m {
                    Mutation::Put { key: k, .. } | Mutation::Delete { key: k } => k == key,
                }) {
                    let parent_key = crate::task_store::key(child.parent.task.id());
                    if key == &parent_key && old == mutation {
                        continue;
                    }
                    return Err(Error::InvalidBatch);
                }
                batch.mutations.push(mutation.clone());
            }
        }
        let parents: Vec<_> = self
            .children
            .iter()
            .filter(|child| !child.staged_parent)
            .map(|child| child.parent.clone())
            .collect();
        self.signals
            .append_session_candidate(batch, &created, &parents)?;
        Ok((
            self.state,
            self.signals.into_batch()?,
            changed,
            self.tasks,
            self.children,
        ))
    }
}
