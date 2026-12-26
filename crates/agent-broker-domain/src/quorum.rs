use std::fmt;
use std::num::NonZeroUsize;

/// Error returned for an invalid Agent Broker cluster quorum configuration.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum QuorumPolicyError {
    /// A Broker cluster must contain at least one node.
    EmptyCluster,
}

impl fmt::Display for QuorumPolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Broker cluster node_count must be at least 1")
    }
}

impl std::error::Error for QuorumPolicyError {}

/// Majority quorum math shared by standalone and future replicated Broker modes.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct QuorumPolicy {
    node_count: NonZeroUsize,
}

impl QuorumPolicy {
    /// Construct quorum policy for `node_count` Broker nodes.
    ///
    /// # Errors
    ///
    /// Returns [`QuorumPolicyError::EmptyCluster`] when `node_count` is zero.
    pub fn new(node_count: usize) -> Result<Self, QuorumPolicyError> {
        NonZeroUsize::new(node_count)
            .map(|node_count| Self { node_count })
            .ok_or(QuorumPolicyError::EmptyCluster)
    }

    /// Return configured Broker node count.
    #[must_use]
    pub const fn node_count(self) -> usize {
        self.node_count.get()
    }

    /// Return majority quorum size: `floor(N / 2) + 1`.
    #[must_use]
    pub const fn majority(self) -> usize {
        (self.node_count() / 2) + 1
    }

    /// Return the number of Broker failures that can be tolerated while retaining quorum.
    #[must_use]
    pub const fn tolerated_failures(self) -> usize {
        self.node_count() - self.majority()
    }

    /// Return whether the configuration tolerates at least one Broker failure.
    #[must_use]
    pub const fn has_high_availability(self) -> bool {
        self.tolerated_failures() > 0
    }

    /// Return whether the cluster membership count is odd.
    #[must_use]
    pub const fn has_odd_membership(self) -> bool {
        self.node_count() % 2 == 1
    }
}

#[cfg(test)]
mod tests {
    use super::QuorumPolicy;

    #[test]
    fn quorum_policy_computes_majority_and_rejects_zero_nodes() {
        assert!(QuorumPolicy::new(0).is_err());
        for (nodes, majority, tolerated, ha, odd) in [
            (1, 1, 0, false, true),
            (2, 2, 0, false, false),
            (3, 2, 1, true, true),
        ] {
            let policy = QuorumPolicy::new(nodes);
            assert_eq!(policy.map(QuorumPolicy::majority), Ok(majority));
            assert_eq!(policy.map(QuorumPolicy::tolerated_failures), Ok(tolerated));
            assert_eq!(policy.map(QuorumPolicy::has_high_availability), Ok(ha));
            assert_eq!(policy.map(QuorumPolicy::has_odd_membership), Ok(odd));
        }
    }
}
