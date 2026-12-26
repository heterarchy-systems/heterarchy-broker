use std::collections::BTreeSet;

use agent_broker_domain::results::StateChangeSet;
use agent_broker_domain::{
    AuthorityFence, AuthorityFenceCheckpoint, BrokerCheckpoint, BrokerState, BrokerStateMachine,
    CommandSessionOwnerCheckpoint, ConsumerGroupCheckpoint, NamespaceCheckpoint, Revision,
    TaskCheckpoint, TaskId, Term,
};
use serde::{Deserialize, Serialize};

use crate::StorageError;
use crate::snapshot_v1::{
    AuthorityFenceWire, CommandSessionOwnerWire, GroupWire, NamespaceWire, SCHEMA_VERSION,
    SESSION_OWNER_SCHEMA_VERSION, TaskWire, authority_fence_from_wire, authority_fence_to_wire,
    command_session_owner_from_wire, command_session_owner_to_wire, group_from_wire, group_to_wire,
    invalid_format, invalid_value, namespace_from_wire, namespace_to_wire, task_from_wire,
    task_to_wire,
};

/// Decoded schema-v1/v2 journal record separated into mutually exclusive domain vs owner variants.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum JournalRecord {
    Domain(DomainJournalMutation),
    CommandSessionOwner(OwnerTransitionJournalRecord),
}

/// Logical domain journal mutation after decoding and domain validation.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DomainJournalMutation {
    pub term: Term,
    pub revision: Revision,
    /// Standalone durable commit position present on schema-v2 records.
    pub standalone_commit_position: Option<u64>,
    pub namespaces: Vec<NamespaceCheckpoint>,
    pub tasks: Vec<TaskCheckpoint>,
    pub deleted_tasks: Vec<TaskId>,
    pub groups: Vec<ConsumerGroupCheckpoint>,
    /// Additive authority fence upserts; empty for records written before the extension.
    pub authority_fences: Vec<AuthorityFenceCheckpoint>,
}

/// Logical schema-v2 command-session owner transition record.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OwnerTransitionJournalRecord {
    pub term: Term,
    pub revision: Revision,
    pub standalone_commit_position: u64,
    pub transition: CommandSessionOwnerTransition,
}

/// Expected pre-image for a durable command-session owner compare-and-swap.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum OwnerTransitionPrior {
    /// No typed owner or legacy generic fence exists yet for this session.
    Initial,
    /// Session already has a typed owner checkpoint.
    TypedOwner(CommandSessionOwnerCheckpoint),
    /// Session is being promoted from an exact legacy generic authority fence.
    LegacyFence(AuthorityFenceCheckpoint),
}

/// One durable typed owner compare-and-swap, including exact legacy promotion evidence when used.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CommandSessionOwnerTransition {
    /// Pre-image verified before applying `next_owner`.
    pub prior: OwnerTransitionPrior,
    /// Committed owner after the transition.
    pub next_owner: CommandSessionOwnerCheckpoint,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JournalMutationWire {
    /// Omitted while empty so authority-free records keep their original bytes; older records decode
    /// to the default.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    authority_fences: Vec<AuthorityFenceWire>,
    /// Present only on one schema-v2 owner acquisition journal record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command_session_owner_transition: Option<CommandSessionOwnerTransitionWire>,
    #[serde(default)]
    deleted_tasks: Vec<String>,
    groups: Vec<GroupWire>,
    namespaces: Vec<NamespaceWire>,
    revision: u64,
    /// Present in schema v2 and incremented for every durable state transition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    standalone_commit_position: Option<u64>,
    schema_version: u64,
    tasks: Vec<TaskWire>,
    term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandSessionOwnerTransitionWire {
    expected_owner: Option<CommandSessionOwnerWire>,
    legacy_authority_fence: Option<AuthorityFenceWire>,
    next_owner: CommandSessionOwnerWire,
}

/// Encode one state-machine change set as an NDJSON record: schema v2 when it carries a standalone
/// commit position, schema v1 otherwise.
pub(crate) fn encode_journal_mutation(
    state: &BrokerState,
    changes: &StateChangeSet,
    standalone_commit_position: Option<u64>,
) -> Result<Vec<u8>, StorageError> {
    let updated_tasks = changes.tasks.iter().collect::<BTreeSet<_>>();
    if changes
        .deleted_tasks
        .iter()
        .any(|task_id| updated_tasks.contains(task_id))
    {
        return Err(invalid_format(
            "journal mutation cannot update and delete the same task",
        ));
    }

    let mut namespaces = changes
        .namespaces
        .iter()
        .map(|namespace_id| {
            state
                .namespace(namespace_id)
                .map(agent_broker_domain::Namespace::checkpoint)
                .map(|checkpoint| namespace_to_wire(&checkpoint))
                .ok_or_else(|| missing_changed_entity("namespace"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    namespaces.sort_by(|left, right| left.namespace_id.cmp(&right.namespace_id));

    let mut tasks = changes
        .tasks
        .iter()
        .map(|task_id| {
            state
                .task(task_id)
                .map(agent_broker_domain::Task::checkpoint)
                .map(|checkpoint| task_to_wire(&checkpoint))
                .ok_or_else(|| missing_changed_entity("task"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    tasks.sort_by(|left, right| left.task_id.cmp(&right.task_id));

    let mut groups = changes
        .groups
        .iter()
        .map(|group_id| {
            state
                .group(group_id)
                .map(agent_broker_domain::ConsumerGroup::checkpoint)
                .map(|checkpoint| group_to_wire(&checkpoint))
                .ok_or_else(|| missing_changed_entity("Consumer Group"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    groups.sort_by(|left, right| left.group_id.cmp(&right.group_id));

    let mut deleted_tasks = changes
        .deleted_tasks
        .iter()
        .map(|task_id| task_id.as_str().to_owned())
        .collect::<Vec<_>>();
    deleted_tasks.sort();

    let mut authority_fences = changes
        .authority_fences
        .iter()
        .map(|key| {
            state
                .authority_fence(key)
                .map(|fence| {
                    authority_fence_to_wire(&AuthorityFenceCheckpoint {
                        key: key.clone(),
                        fence: fence.clone(),
                    })
                })
                .ok_or_else(|| missing_changed_entity("authority fence"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    authority_fences.sort_by(|left, right| left.key.cmp(&right.key));

    let wire = JournalMutationWire {
        authority_fences,
        command_session_owner_transition: None,
        deleted_tasks,
        groups,
        namespaces,
        revision: state.revision().get(),
        standalone_commit_position,
        schema_version: if standalone_commit_position.is_some() {
            SESSION_OWNER_SCHEMA_VERSION
        } else {
            SCHEMA_VERSION
        },
        tasks,
        term: state.term().get(),
    };
    encode_record(&wire)
}

fn encode_record(wire: &JournalMutationWire) -> Result<Vec<u8>, StorageError> {
    let mut encoded =
        serde_json::to_vec(wire).map_err(|error| StorageError::Serialization(error.to_string()))?;
    encoded.push(b'\n');
    Ok(encoded)
}

pub(crate) fn encode_command_session_owner_transition(
    state: &BrokerState,
    transition: &CommandSessionOwnerTransition,
    standalone_commit_position: u64,
) -> Result<Vec<u8>, StorageError> {
    let (expected_owner, legacy_authority_fence) = match &transition.prior {
        OwnerTransitionPrior::Initial => (None, None),
        OwnerTransitionPrior::TypedOwner(owner) => {
            (Some(command_session_owner_to_wire(owner)), None)
        }
        OwnerTransitionPrior::LegacyFence(fence) => (None, Some(authority_fence_to_wire(fence))),
    };
    let wire = JournalMutationWire {
        authority_fences: Vec::new(),
        command_session_owner_transition: Some(CommandSessionOwnerTransitionWire {
            expected_owner,
            legacy_authority_fence,
            next_owner: command_session_owner_to_wire(&transition.next_owner),
        }),
        deleted_tasks: Vec::new(),
        groups: Vec::new(),
        namespaces: Vec::new(),
        revision: state.revision().get(),
        standalone_commit_position: Some(standalone_commit_position),
        schema_version: SESSION_OWNER_SCHEMA_VERSION,
        tasks: Vec::new(),
        term: state.term().get(),
    };
    encode_record(&wire)
}

/// Decode one strict journal schema-v1/v2 record.
///
/// # Errors
///
/// Returns [`StorageError`] for malformed JSON, unknown root fields, unsupported schema, invalid
/// identities/state payloads, non-positive journal revision, or update/delete overlap.
pub fn decode_journal_mutation(bytes: &[u8]) -> Result<JournalRecord, StorageError> {
    let mut wire: JournalMutationWire = serde_json::from_slice(bytes)
        .map_err(|error| invalid_format(format!("invalid journal record JSON: {error}")))?;
    let standalone_commit_position = match (wire.schema_version, wire.standalone_commit_position) {
        (SCHEMA_VERSION, None) => None,
        (SESSION_OWNER_SCHEMA_VERSION, Some(position)) if position > 0 => Some(position),
        (SCHEMA_VERSION, Some(_)) => {
            return Err(invalid_format(
                "schema-v1 journal record cannot contain a standalone commit position",
            ));
        }
        (SESSION_OWNER_SCHEMA_VERSION, _) => {
            return Err(invalid_format(
                "schema-v2 journal record requires a positive standalone commit position",
            ));
        }
        _ => return Err(StorageError::UnsupportedSchemaVersion(wire.schema_version)),
    };
    let command_session_owner_transition = wire
        .command_session_owner_transition
        .take()
        .map(command_session_owner_transition_from_wire)
        .transpose()?;
    if wire.schema_version == SCHEMA_VERSION && command_session_owner_transition.is_some() {
        return Err(invalid_format(
            "schema-v1 journal record cannot contain a command-session owner transition",
        ));
    }
    let has_domain_changes = !wire.namespaces.is_empty()
        || !wire.tasks.is_empty()
        || !wire.deleted_tasks.is_empty()
        || !wire.groups.is_empty()
        || !wire.authority_fences.is_empty();
    let term = Term::new(wire.term).map_err(invalid_value("term"))?;
    let revision = Revision::new(wire.revision);
    if let Some(transition) = command_session_owner_transition {
        if has_domain_changes {
            return Err(invalid_format(
                "command-session owner transition cannot share a domain mutation record",
            ));
        }
        let Some(standalone_commit_position) = standalone_commit_position else {
            return Err(invalid_format(
                "command-session owner transition requires a positive standalone commit position",
            ));
        };
        return Ok(JournalRecord::CommandSessionOwner(
            OwnerTransitionJournalRecord {
                term,
                revision,
                standalone_commit_position,
                transition,
            },
        ));
    }
    if wire.revision == 0 {
        return Err(invalid_format("journal revision must be positive"));
    }
    decode_domain_journal_mutation(term, revision, standalone_commit_position, wire)
}

fn decode_domain_journal_mutation(
    term: Term,
    revision: Revision,
    standalone_commit_position: Option<u64>,
    wire: JournalMutationWire,
) -> Result<JournalRecord, StorageError> {
    let deleted_tasks = wire
        .deleted_tasks
        .into_iter()
        .map(|task_id| TaskId::new(task_id).map_err(invalid_value("deleted task ID")))
        .collect::<Result<Vec<_>, _>>()?;
    let tasks = wire
        .tasks
        .into_iter()
        .map(task_from_wire)
        .collect::<Result<Vec<_>, _>>()?;
    let updated = tasks
        .iter()
        .map(|task| &task.task_id)
        .collect::<BTreeSet<_>>();
    if deleted_tasks
        .iter()
        .any(|task_id| updated.contains(task_id))
    {
        return Err(invalid_format(
            "journal record updates and deletes the same task",
        ));
    }
    Ok(JournalRecord::Domain(DomainJournalMutation {
        term,
        revision,
        standalone_commit_position,
        namespaces: wire
            .namespaces
            .into_iter()
            .map(namespace_from_wire)
            .collect::<Result<Vec<_>, _>>()?,
        tasks,
        deleted_tasks,
        groups: wire
            .groups
            .into_iter()
            .map(group_from_wire)
            .collect::<Result<Vec<_>, _>>()?,
        authority_fences: wire
            .authority_fences
            .into_iter()
            .map(authority_fence_from_wire)
            .collect::<Result<Vec<_>, _>>()?,
    }))
}

fn command_session_owner_transition_from_wire(
    wire: CommandSessionOwnerTransitionWire,
) -> Result<CommandSessionOwnerTransition, StorageError> {
    let prior = match (wire.expected_owner, wire.legacy_authority_fence) {
        (None, None) => OwnerTransitionPrior::Initial,
        (Some(owner), None) => {
            OwnerTransitionPrior::TypedOwner(command_session_owner_from_wire(owner)?)
        }
        (None, Some(fence)) => OwnerTransitionPrior::LegacyFence(authority_fence_from_wire(fence)?),
        (Some(_), Some(_)) => {
            return Err(invalid_format(
                "typed command-session owner cannot be promoted from a generic authority fence",
            ));
        }
    };
    Ok(CommandSessionOwnerTransition {
        prior,
        next_owner: command_session_owner_from_wire(wire.next_owner)?,
    })
}

/// Apply one decoded journal record transactionally to a logical checkpoint.
///
/// Stale pre-compaction records at or below the snapshot revision are ignored. A forward revision gap, backward term, local entity revision rollback, or invalid
/// resulting checkpoint fails closed without mutating the caller's checkpoint.
///
/// # Errors
///
/// Returns [`StorageError`] for any ordering or logical state violation.
pub fn apply_journal_mutation(
    checkpoint: &mut BrokerCheckpoint,
    record: JournalRecord,
) -> Result<bool, StorageError> {
    let mutation = match record {
        JournalRecord::CommandSessionOwner(record) => {
            return apply_command_session_owner_transition(
                checkpoint,
                record.term,
                record.revision,
                record.standalone_commit_position,
                record.transition,
            );
        }
        JournalRecord::Domain(mutation) => mutation,
    };
    if mutation.revision <= checkpoint.revision {
        return Ok(false);
    }
    let expected = checkpoint
        .revision
        .next()
        .map_err(|error| invalid_format(error.to_string()))?;
    if mutation.revision != expected {
        return Err(StorageError::RevisionGap {
            expected,
            actual: mutation.revision,
        });
    }
    if mutation.term < checkpoint.term {
        return Err(StorageError::BackwardTerm {
            current: checkpoint.term,
            incoming: mutation.term,
        });
    }
    let next_commit_position = checkpoint
        .standalone_commit_position
        .checked_add(1)
        .ok_or_else(|| invalid_format("standalone commit position is exhausted"))?;
    let standalone_commit_position = match mutation.standalone_commit_position {
        Some(position) if position == next_commit_position => position,
        None if next_commit_position == mutation.revision.get() => next_commit_position,
        _ => {
            return Err(invalid_format(
                "journal commit position is not the next durable state transition",
            ));
        }
    };

    let mut authority_fence_keys = BTreeSet::new();
    for fence in &mutation.authority_fences {
        if !authority_fence_keys.insert(&fence.key) {
            return Err(invalid_format(
                "journal mutation contains duplicate authority fence keys",
            ));
        }
    }

    let mut candidate = checkpoint.clone();
    candidate.command_session_owners.clear();
    merge_mutation(&mut candidate, mutation.clone(), standalone_commit_position)?;
    BrokerStateMachine::from_checkpoint(candidate)?;
    // The merge cannot fail now: the copy above accepted the same mutation.
    merge_mutation(checkpoint, mutation, standalone_commit_position)?;
    Ok(true)
}

fn merge_mutation(
    checkpoint: &mut BrokerCheckpoint,
    mutation: DomainJournalMutation,
    standalone_commit_position: u64,
) -> Result<(), StorageError> {
    for namespace in mutation.namespaces {
        upsert(
            &mut checkpoint.namespaces,
            namespace,
            "namespace",
            |item| &item.namespace_id,
            |item| item.revision,
        )?;
    }
    for group in mutation.groups {
        upsert(
            &mut checkpoint.groups,
            group,
            "Consumer Group",
            |item| &item.group_id,
            |item| item.revision,
        )?;
    }
    for task in mutation.tasks {
        upsert(
            &mut checkpoint.tasks,
            task,
            "task",
            |item| &item.task_id,
            |item| item.revision,
        )?;
    }
    for fence in mutation.authority_fences {
        upsert_authority_fence(&mut checkpoint.authority_fences, fence)?;
    }
    let deleted = mutation.deleted_tasks.into_iter().collect::<BTreeSet<_>>();
    checkpoint
        .tasks
        .retain(|task| !deleted.contains(&task.task_id));
    checkpoint.term = mutation.term;
    checkpoint.revision = mutation.revision;
    checkpoint.standalone_commit_position = standalone_commit_position;
    sort_checkpoint(checkpoint);
    Ok(())
}

fn apply_command_session_owner_transition(
    checkpoint: &mut BrokerCheckpoint,
    term: Term,
    revision: Revision,
    standalone_commit_position: u64,
    transition: CommandSessionOwnerTransition,
) -> Result<bool, StorageError> {
    let session_id = &transition.next_owner.session_id;
    let current_index = checkpoint
        .command_session_owners
        .iter()
        .position(|owner| owner.session_id == *session_id);
    let current = current_index.map(|index| &checkpoint.command_session_owners[index]);
    if owner_transition_is_stale(
        checkpoint,
        revision,
        standalone_commit_position,
        current,
        &transition.next_owner,
    ) {
        return Ok(false);
    }
    let next_commit_position = validate_owner_transition_context(
        checkpoint,
        term,
        revision,
        standalone_commit_position,
        current,
        &transition,
    )?;
    validate_owner_transition_shape(checkpoint, current, &transition)?;

    let mut domain_checkpoint = checkpoint.clone();
    domain_checkpoint.command_session_owners.clear();
    domain_checkpoint.standalone_commit_position = next_commit_position;
    BrokerStateMachine::from_checkpoint(domain_checkpoint)?;
    if let Some(index) = current_index {
        checkpoint.command_session_owners[index] = transition.next_owner;
    } else {
        checkpoint
            .command_session_owners
            .push(transition.next_owner);
    }
    checkpoint
        .command_session_owners
        .sort_by(|left, right| left.session_id.cmp(&right.session_id));
    checkpoint.standalone_commit_position = next_commit_position;
    Ok(true)
}

fn owner_transition_is_stale(
    checkpoint: &BrokerCheckpoint,
    revision: Revision,
    standalone_commit_position: u64,
    current: Option<&CommandSessionOwnerCheckpoint>,
    next: &CommandSessionOwnerCheckpoint,
) -> bool {
    current.is_some_and(|current| {
        (current.owner_epoch > next.owner_epoch
            || (current.owner_epoch == next.owner_epoch
                && current.owner_instance_id == next.owner_instance_id))
            && revision <= checkpoint.revision
            && standalone_commit_position <= checkpoint.standalone_commit_position
    })
}

fn validate_owner_transition_context(
    checkpoint: &BrokerCheckpoint,
    term: Term,
    revision: Revision,
    standalone_commit_position: u64,
    current: Option<&CommandSessionOwnerCheckpoint>,
    transition: &CommandSessionOwnerTransition,
) -> Result<u64, StorageError> {
    if term < checkpoint.term {
        return Err(StorageError::BackwardTerm {
            current: checkpoint.term,
            incoming: term,
        });
    }
    if term != checkpoint.term {
        return Err(invalid_format(
            "command-session owner transition cannot change Broker term",
        ));
    }
    let expected_owner = match &transition.prior {
        OwnerTransitionPrior::TypedOwner(owner) => {
            if owner.session_id != transition.next_owner.session_id {
                return Err(invalid_format(
                    "owner transition expected owner belongs to another command session",
                ));
            }
            Some(owner)
        }
        OwnerTransitionPrior::Initial | OwnerTransitionPrior::LegacyFence(_) => None,
    };
    if revision != checkpoint.revision {
        return Err(invalid_format(
            "command-session owner transition revision must match the current checkpoint",
        ));
    }
    if current != expected_owner {
        return Err(invalid_format(
            "command-session owner transition compare-and-swap did not match",
        ));
    }
    let next_commit_position = checkpoint
        .standalone_commit_position
        .checked_add(1)
        .ok_or_else(|| invalid_format("standalone commit position is exhausted"))?;
    if standalone_commit_position != next_commit_position {
        return Err(invalid_format(
            "owner transition commit position is not the next durable state transition",
        ));
    }
    Ok(next_commit_position)
}

fn validate_owner_transition_shape(
    checkpoint: &BrokerCheckpoint,
    current: Option<&CommandSessionOwnerCheckpoint>,
    transition: &CommandSessionOwnerTransition,
) -> Result<(), StorageError> {
    match (current, &transition.prior) {
        (Some(current), OwnerTransitionPrior::TypedOwner(_)) => {
            let next_epoch = current
                .owner_epoch
                .checked_add(1)
                .ok_or_else(|| invalid_format("command-session owner epoch is exhausted"))?;
            if transition.next_owner.owner_epoch != next_epoch
                || transition.next_owner.owner_instance_id == current.owner_instance_id
            {
                return Err(invalid_format(
                    "typed owner transition must advance exactly one epoch to a different owner",
                ));
            }
        }
        (None, OwnerTransitionPrior::LegacyFence(legacy_fence)) => {
            validate_legacy_owner_promotion(checkpoint, legacy_fence, &transition.next_owner)?;
        }
        (None, OwnerTransitionPrior::Initial) => {
            if transition.next_owner.owner_epoch != 1
                || checkpoint
                    .authority_fences
                    .iter()
                    .any(|fence| fence.key.as_str() == transition.next_owner.session_id)
            {
                return Err(invalid_format(
                    "new command-session owner must begin at epoch 1 without a generic fence",
                ));
            }
        }
        (Some(_), OwnerTransitionPrior::LegacyFence(_)) => {
            return Err(invalid_format(
                "typed command-session owner cannot be promoted from a generic authority fence",
            ));
        }
        (Some(_), OwnerTransitionPrior::Initial) | (None, OwnerTransitionPrior::TypedOwner(_)) => {
            return Err(invalid_format(
                "command-session owner transition compare-and-swap did not match",
            ));
        }
    }
    Ok(())
}

fn validate_legacy_owner_promotion(
    checkpoint: &BrokerCheckpoint,
    legacy_fence: &AuthorityFenceCheckpoint,
    next_owner: &CommandSessionOwnerCheckpoint,
) -> Result<(), StorageError> {
    if legacy_fence.key.as_str() != next_owner.session_id {
        return Err(invalid_format(
            "legacy authority fence key does not match command session",
        ));
    }
    let AuthorityFence::Record {
        revision: legacy_revision,
        owner_instance_id: legacy_owner,
        ..
    } = &legacy_fence.fence
    else {
        return Err(invalid_format(
            "released generic authority fence cannot become a command-session owner",
        ));
    };
    let existing_fence = checkpoint
        .authority_fences
        .iter()
        .find(|fence| fence.key == legacy_fence.key);
    if existing_fence != Some(legacy_fence) {
        return Err(invalid_format(
            "legacy authority fence changed before owner promotion",
        ));
    }
    let same_owner_epoch = next_owner.owner_epoch == legacy_revision.get()
        && next_owner.owner_instance_id == legacy_owner.as_str();
    let takeover_epoch = legacy_revision
        .get()
        .checked_add(1)
        .is_some_and(|epoch| next_owner.owner_epoch == epoch)
        && next_owner.owner_instance_id != legacy_owner.as_str();
    if !same_owner_epoch && !takeover_epoch {
        return Err(invalid_format(
            "legacy owner promotion must verify the same instance or advance one epoch",
        ));
    }
    Ok(())
}

fn upsert<T, K: Eq>(
    values: &mut Vec<T>,
    incoming: T,
    entity: &'static str,
    key: fn(&T) -> &K,
    revision: fn(&T) -> Revision,
) -> Result<(), StorageError> {
    let Some(existing) = values.iter_mut().find(|item| key(item) == key(&incoming)) else {
        values.push(incoming);
        return Ok(());
    };
    if revision(&incoming) < revision(existing) {
        return Err(StorageError::EntityRevisionRollback { entity });
    }
    *existing = incoming;
    Ok(())
}

fn upsert_authority_fence(
    values: &mut Vec<AuthorityFenceCheckpoint>,
    incoming: AuthorityFenceCheckpoint,
) -> Result<(), StorageError> {
    if let Some(existing) = values.iter_mut().find(|item| item.key == incoming.key) {
        ensure_authority_transition(Some(&existing.fence), &incoming.fence)?;
        *existing = incoming;
    } else {
        ensure_authority_transition(None, &incoming.fence)?;
        values.push(incoming);
    }
    Ok(())
}

/// Enforce the domain authority record/release transition matrix while replaying persisted state.
fn ensure_authority_transition(
    current: Option<&agent_broker_domain::AuthorityFence>,
    incoming: &agent_broker_domain::AuthorityFence,
) -> Result<(), StorageError> {
    use agent_broker_domain::AuthorityFence::{Record, Released};

    let valid = match (current, incoming) {
        (None, Record { .. }) => true,
        (None, Released { .. }) => false,
        (
            Some(Record {
                revision: current_revision,
                authority_id: current_authority_id,
                owner_instance_id: current_owner_instance_id,
            }),
            Record {
                revision: incoming_revision,
                authority_id: incoming_authority_id,
                owner_instance_id: incoming_owner_instance_id,
            },
        ) => {
            (incoming_revision == current_revision
                && incoming_authority_id == current_authority_id
                && incoming_owner_instance_id == current_owner_instance_id)
                || (incoming_revision > current_revision
                    && incoming_authority_id != current_authority_id)
        }
        (
            Some(Record {
                revision: current_revision,
                ..
            }),
            Released {
                revision: incoming_revision,
            },
        ) => incoming_revision == current_revision,
        (
            Some(Released {
                revision: current_floor,
            }),
            Released {
                revision: incoming_floor,
            },
        ) => incoming_floor == current_floor,
        (
            Some(Released {
                revision: current_floor,
            }),
            Record {
                revision: incoming_revision,
                ..
            },
        ) => incoming_revision > current_floor,
    };
    if valid {
        return Ok(());
    }
    if current.is_some_and(|current| incoming.revision() < current.revision()) {
        return Err(StorageError::EntityRevisionRollback {
            entity: "authority fence",
        });
    }
    Err(invalid_format(
        "journal authority fence transition is not domain-valid",
    ))
}

fn sort_checkpoint(checkpoint: &mut BrokerCheckpoint) {
    checkpoint
        .authority_fences
        .sort_by(|left, right| left.key.cmp(&right.key));
    checkpoint
        .namespaces
        .sort_by(|left, right| left.namespace_id.cmp(&right.namespace_id));
    checkpoint
        .tasks
        .sort_by(|left, right| left.task_id.cmp(&right.task_id));
    checkpoint
        .groups
        .sort_by(|left, right| left.group_id.cmp(&right.group_id));
    checkpoint
        .command_session_owners
        .sort_by(|left, right| left.session_id.cmp(&right.session_id));
    for group in &mut checkpoint.groups {
        group
            .members
            .sort_by(|left, right| left.member_id.cmp(&right.member_id));
    }
}

fn missing_changed_entity(entity: &'static str) -> StorageError {
    invalid_format(format!(
        "changed {entity} is absent from authoritative state"
    ))
}

#[cfg(test)]
mod tests {
    use super::decode_journal_mutation;
    use crate::StorageError;

    #[test]
    fn journal_decoder_rejects_conflicting_owner_transition_priors() -> Result<(), serde_json::Error>
    {
        let payload = serde_json::json!({
            "schema_version": 2,
            "term": 1,
            "revision": 1,
            "standalone_commit_position": 2,
            "namespaces": [],
            "groups": [],
            "tasks": [],
            "deleted_tasks": [],
            "command_session_owner_transition": {
                "expected_owner": {
                    "session_id": "session-a",
                    "owner_epoch": 1,
                    "owner_instance_id": "owner-1"
                },
                "legacy_authority_fence": {
                    "key": "session-a",
                    "kind": "record",
                    "revision": 1,
                    "authority_id": "auth-1",
                    "owner_instance_id": "owner-1"
                },
                "next_owner": {
                    "session_id": "session-a",
                    "owner_epoch": 2,
                    "owner_instance_id": "owner-2"
                }
            }
        });
        let encoded = serde_json::to_vec(&payload)?;
        assert!(matches!(
            decode_journal_mutation(&encoded),
            Err(StorageError::InvalidFormat(_))
        ));
        Ok(())
    }
}
