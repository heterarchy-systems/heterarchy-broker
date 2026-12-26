use std::collections::BTreeMap;

use crate::authority::{record_authority_fence, release_authority_fence};
use crate::commands::{
    AdvanceTermCommand, EnsureConsumerGroupCommand, EnsureNamespaceCommand, HeartbeatCommand,
    JoinConsumerGroupCommand, LeaveConsumerGroupCommand, ReapStaleMembersCommand,
    RecordAuthorityFenceCommand, ReleaseAuthorityFenceCommand,
};
use crate::group::GroupCoordinator;
use crate::results::{
    AuthorityRecordedResult, AuthorityReleasedResult, ConsumerGroupResult, HeartbeatResult,
    MutationMetadata, NamespaceResult, StaleMembersReapedResult, TermAdvancedResult,
};
use crate::{
    ConsumerGroup, ConsumerGroupError, ConsumerGroupId, ConsumerId, Generation, HeartbeatOutcome,
    JoinOutcome, NamespaceId, Term,
};

use super::{BrokerStateMachine, Namespace, StateMachineError};

impl BrokerStateMachine {
    pub(super) fn ensure_namespace(
        &mut self,
        command: EnsureNamespaceCommand,
    ) -> Result<NamespaceResult, StateMachineError> {
        if let Some(namespace) = self.state.namespaces.get(&command.namespace_id) {
            return Ok(NamespaceResult {
                metadata: self.metadata(),
                namespace_id: namespace.namespace_id().clone(),
                namespace_revision: namespace.revision(),
            });
        }
        if command.max_namespaces == 0 {
            return Err(StateMachineError::InvalidCapacity {
                field: "max_namespaces",
            });
        }
        if self.state.namespaces.len() >= command.max_namespaces {
            return Err(StateMachineError::CapacityExceeded {
                resource: "Broker namespace",
                max: command.max_namespaces,
            });
        }

        let next_revision = self.state.revision.next()?;
        let namespace_id = command.namespace_id;
        let namespace = Namespace::new(namespace_id.clone());
        let namespace_revision = namespace.revision();
        self.state
            .namespaces
            .insert(namespace_id.clone(), namespace);
        self.state.revision = next_revision;
        self.changed_namespaces.insert(namespace_id.clone());
        Ok(NamespaceResult {
            metadata: self.metadata(),
            namespace_id,
            namespace_revision,
        })
    }

    pub(super) fn ensure_consumer_group(
        &mut self,
        command: EnsureConsumerGroupCommand,
    ) -> Result<ConsumerGroupResult, StateMachineError> {
        self.require_namespace(&command.namespace_id)?;
        if let Some(group) = self.state.groups.get(&command.group_id) {
            if group.namespace_id() != &command.namespace_id {
                return Err(StateMachineError::ConsumerGroupConflict(command.group_id));
            }
            return Ok(Self::consumer_group_result(self.metadata(), group));
        }
        if command.max_namespace_groups == 0 {
            return Err(StateMachineError::InvalidCapacity {
                field: "max_namespace_groups",
            });
        }
        let current_count = self
            .namespace_group_counts
            .get(&command.namespace_id)
            .copied()
            .unwrap_or(0);
        if current_count >= command.max_namespace_groups {
            return Err(StateMachineError::CapacityExceeded {
                resource: "Broker Consumer Group",
                max: command.max_namespace_groups,
            });
        }

        let next_revision = self.state.revision.next()?;
        let namespace_id = command.namespace_id;
        let group_id = command.group_id;
        let group = ConsumerGroup::new(group_id.clone(), namespace_id.clone());
        self.state.groups.insert(group_id.clone(), group);
        self.namespace_group_counts
            .insert(namespace_id, current_count + 1);
        self.state.revision = next_revision;
        self.changed_groups.insert(group_id.clone());
        let group = self
            .state
            .groups
            .get(&group_id)
            .ok_or_else(|| StateMachineError::ConsumerGroupConflict(group_id.clone()))?;
        Ok(Self::consumer_group_result(self.metadata(), group))
    }

    pub(super) fn join_consumer_group(
        &mut self,
        command: JoinConsumerGroupCommand,
    ) -> Result<ConsumerGroupResult, StateMachineError> {
        let next_global_revision = self.state.revision.next()?;
        let outcome = GroupCoordinator::join(
            &mut self.state.groups,
            &command.group_id,
            command.member_id,
            command.capabilities,
            command.now_ms,
            command.max_group_members,
        )?;
        let (group_id, generation, group_revision, member_count) = {
            let group = self.state.groups.get(&command.group_id).ok_or_else(|| {
                StateMachineError::ConsumerGroupNotFound(command.group_id.clone())
            })?;
            (
                group.group_id().clone(),
                group.generation(),
                group.revision(),
                group.consumer_count(),
            )
        };
        if outcome != JoinOutcome::Unchanged {
            self.state.revision = next_global_revision;
            self.changed_groups.insert(group_id.clone());
        }
        Ok(ConsumerGroupResult {
            metadata: self.metadata(),
            group_id,
            generation,
            group_revision,
            member_count,
        })
    }

    pub(super) fn heartbeat(
        &mut self,
        command: HeartbeatCommand,
    ) -> Result<HeartbeatResult, StateMachineError> {
        let next_global_revision = self.state.revision.next()?;
        let outcome = GroupCoordinator::heartbeat(
            &mut self.state.groups,
            &command.group_id,
            &command.member_id,
            command.expected_generation,
            command.now_ms,
        )?;
        let (group_id, generation, member_revision) = {
            let group = self.state.groups.get(&command.group_id).ok_or_else(|| {
                StateMachineError::ConsumerGroupNotFound(command.group_id.clone())
            })?;
            let member_revision = group
                .consumer(&command.member_id)
                .map(crate::Consumer::revision)
                .ok_or_else(|| {
                    StateMachineError::ConsumerGroupTransition(ConsumerGroupError::MemberNotFound(
                        command.member_id.clone(),
                    ))
                })?;
            (
                group.group_id().clone(),
                group.generation(),
                member_revision,
            )
        };
        if outcome == HeartbeatOutcome::Updated {
            self.state.revision = next_global_revision;
            self.changed_groups.insert(group_id.clone());
        }
        Ok(HeartbeatResult {
            metadata: self.metadata(),
            group_id,
            member_id: command.member_id,
            generation,
            member_revision,
        })
    }

    pub(super) fn leave_consumer_group(
        &mut self,
        command: &LeaveConsumerGroupCommand,
    ) -> Result<ConsumerGroupResult, StateMachineError> {
        let next_global_revision = self.state.revision.next()?;
        self.preflight_member_lease_requeue(&command.group_id, &command.member_id)?;
        let _removed_member = GroupCoordinator::leave(
            &mut self.state.groups,
            &command.group_id,
            &command.member_id,
            command.expected_generation,
        )?;
        let (group_id, generation, group_revision, member_count) = {
            let group = self.state.groups.get(&command.group_id).ok_or_else(|| {
                StateMachineError::ConsumerGroupNotFound(command.group_id.clone())
            })?;
            (
                group.group_id().clone(),
                group.generation(),
                group.revision(),
                group.consumer_count(),
            )
        };
        self.requeue_member_leases(&group_id, &command.member_id)?;
        self.state.revision = next_global_revision;
        self.changed_groups.insert(group_id.clone());
        Ok(ConsumerGroupResult {
            metadata: self.metadata(),
            group_id,
            generation,
            group_revision,
            member_count,
        })
    }

    pub(super) fn reap_stale_members(
        &mut self,
        command: ReapStaleMembersCommand,
    ) -> Result<StaleMembersReapedResult, StateMachineError> {
        if command.max_members == 0 {
            return Err(StateMachineError::InvalidCapacity {
                field: "max_members",
            });
        }

        let mut candidates = self
            .state
            .groups
            .iter()
            .flat_map(|(group_id, group)| {
                group
                    .consumers()
                    .filter(|member| member.last_heartbeat_at_ms() <= command.stale_before_ms)
                    .map(|member| {
                        (
                            member.last_heartbeat_at_ms(),
                            group_id.clone(),
                            member.consumer_id().clone(),
                        )
                    })
            })
            .collect::<Vec<_>>();
        candidates.sort_unstable();
        candidates.truncate(command.max_members);
        if candidates.is_empty() {
            return Ok(StaleMembersReapedResult {
                metadata: self.metadata(),
                reaped_count: 0,
                affected_group_count: 0,
            });
        }

        let mut selected_members = BTreeMap::<ConsumerGroupId, Vec<ConsumerId>>::new();
        for (_, group_id, member_id) in candidates {
            selected_members
                .entry(group_id)
                .or_default()
                .push(member_id);
        }

        let next_global_revision = self.state.revision.next()?;
        for (group_id, member_ids) in &selected_members {
            let group = self
                .state
                .groups
                .get(group_id)
                .ok_or_else(|| StateMachineError::ConsumerGroupNotFound(group_id.clone()))?;
            group.generation().next()?;
            group.revision().next()?;
            for member_id in member_ids {
                self.preflight_member_lease_requeue(group_id, member_id)?;
            }
        }

        let mut reaped_count = 0;
        let mut affected_group_ids = Vec::with_capacity(selected_members.len());
        for (group_id, member_ids) in selected_members {
            let removed = GroupCoordinator::reap_stale_members(
                &mut self.state.groups,
                &group_id,
                command.stale_before_ms,
                member_ids.len(),
            )?;
            if !removed.is_empty() {
                reaped_count += removed.len();
                for member in &removed {
                    self.requeue_member_leases(&group_id, member.consumer_id())?;
                }
                affected_group_ids.push(group_id);
            }
        }

        if reaped_count > 0 {
            self.state.revision = next_global_revision;
            self.changed_groups
                .extend(affected_group_ids.iter().cloned());
        }
        Ok(StaleMembersReapedResult {
            metadata: self.metadata(),
            reaped_count,
            affected_group_count: affected_group_ids.len(),
        })
    }

    pub(super) fn advance_term(
        &mut self,
        command: AdvanceTermCommand,
    ) -> Result<TermAdvancedResult, StateMachineError> {
        self.require_term(command.expected_term)?;
        if command.new_term <= self.state.term {
            return Err(StateMachineError::NewTermNotGreater {
                current: self.state.term,
                proposed: command.new_term,
            });
        }
        let next_revision = self.state.revision.next()?;
        self.state.term = command.new_term;
        self.state.revision = next_revision;
        Ok(TermAdvancedResult {
            metadata: self.metadata(),
        })
    }

    pub(super) fn record_authority_fence(
        &mut self,
        command: RecordAuthorityFenceCommand,
    ) -> Result<AuthorityRecordedResult, StateMachineError> {
        let next_fence = record_authority_fence(
            &self.state.authority_fences,
            command.key.clone(),
            command.revision,
            command.authority_id,
            command.owner_instance_id,
            command.max_authority_fences,
        )
        .map_err(StateMachineError::AuthorityFence)?;
        let key = command.key;
        if let Some(fence) = next_fence {
            let next_revision = self.state.revision.next()?;
            self.state.authority_fences.insert(key.clone(), fence);
            self.state.revision = next_revision;
            self.changed_authority_fences.insert(key.clone());
        }
        Ok(AuthorityRecordedResult {
            metadata: self.metadata(),
            key,
            recorded_revision: command.revision,
        })
    }

    pub(super) fn release_authority_fence(
        &mut self,
        command: ReleaseAuthorityFenceCommand,
    ) -> Result<AuthorityReleasedResult, StateMachineError> {
        let tombstone = release_authority_fence(
            &self.state.authority_fences,
            command.key.clone(),
            command.expected_revision,
            &command.owner_instance_id,
        )
        .map_err(StateMachineError::AuthorityFence)?;
        let key = command.key;
        if let Some(fence) = tombstone {
            let next_revision = self.state.revision.next()?;
            self.state.authority_fences.insert(key.clone(), fence);
            self.state.revision = next_revision;
            self.changed_authority_fences.insert(key.clone());
        }
        Ok(AuthorityReleasedResult {
            metadata: self.metadata(),
            key,
            floor_revision: command.expected_revision,
        })
    }

    pub(super) fn require_term(&self, expected: Term) -> Result<(), StateMachineError> {
        if self.state.term == expected {
            return Ok(());
        }
        Err(StateMachineError::StaleTerm {
            expected,
            actual: self.state.term,
        })
    }

    pub(super) fn require_group_member(
        &self,
        group_id: &ConsumerGroupId,
        member_id: &ConsumerId,
        expected_generation: Generation,
    ) -> Result<(NamespaceId, Generation), StateMachineError> {
        GroupCoordinator::require_member(
            &self.state.groups,
            group_id,
            member_id,
            expected_generation,
        )
        .map_err(StateMachineError::from)
    }

    pub(super) fn require_current_group_member(
        &self,
        group_id: &ConsumerGroupId,
        member_id: &ConsumerId,
    ) -> Result<NamespaceId, StateMachineError> {
        GroupCoordinator::require_current_member(&self.state.groups, group_id, member_id)
            .map_err(StateMachineError::from)
    }

    pub(super) fn require_namespace(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<(), StateMachineError> {
        if self.state.namespaces.contains_key(namespace_id) {
            return Ok(());
        }
        Err(StateMachineError::NamespaceNotFound(namespace_id.clone()))
    }

    fn consumer_group_result(
        metadata: MutationMetadata,
        group: &ConsumerGroup,
    ) -> ConsumerGroupResult {
        ConsumerGroupResult {
            metadata,
            group_id: group.group_id().clone(),
            generation: group.generation(),
            group_revision: group.revision(),
            member_count: group.consumer_count(),
        }
    }
}
