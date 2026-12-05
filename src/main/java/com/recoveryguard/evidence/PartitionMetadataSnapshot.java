package com.recoveryguard.evidence;

import java.util.Set;

/**
 * Read-only metadata for one Kafka partition at one observation time.
 *
 * <p>ELR candidate sets are metadata observations. Empty sets do not prove that
 * the ELR feature is disabled. Feature capability must be checked separately.</p>
 *
 * <p>A null leaderId means that Kafka reported no current leader.</p>
 */
public record PartitionMetadataSnapshot(
        Integer leaderId,
        Set<Integer> replicaIds,
        Set<Integer> isrIds,
        Set<Integer> eligibleLeaderReplicaIds,
        Set<Integer> lastKnownEligibleLeaderReplicaIds
) {
    public PartitionMetadataSnapshot(
            Integer leaderId,
            Set<Integer> replicaIds,
            Set<Integer> isrIds
    ) {
        this(leaderId, replicaIds, isrIds, Set.of(), Set.of());
    }

    public PartitionMetadataSnapshot {
        if (leaderId != null && leaderId < 0) {
            throw new IllegalArgumentException("leaderId cannot be negative");
        }
        if (replicaIds == null || isrIds == null
                || eligibleLeaderReplicaIds == null
                || lastKnownEligibleLeaderReplicaIds == null) {
            throw new IllegalArgumentException("partition replica metadata sets are required");
        }

        replicaIds = Set.copyOf(replicaIds);
        isrIds = Set.copyOf(isrIds);
        eligibleLeaderReplicaIds = Set.copyOf(eligibleLeaderReplicaIds);
        lastKnownEligibleLeaderReplicaIds = Set.copyOf(lastKnownEligibleLeaderReplicaIds);

        requireBrokerIds(replicaIds, "replicaIds");
        requireBrokerIds(isrIds, "isrIds");
        requireBrokerIds(eligibleLeaderReplicaIds, "eligibleLeaderReplicaIds");
        requireBrokerIds(lastKnownEligibleLeaderReplicaIds, "lastKnownEligibleLeaderReplicaIds");

        if (!replicaIds.containsAll(isrIds)) {
            throw new IllegalArgumentException("isrIds must be a subset of replicaIds");
        }
        if (!replicaIds.containsAll(eligibleLeaderReplicaIds)) {
            throw new IllegalArgumentException("eligibleLeaderReplicaIds must be a subset of replicaIds");
        }
        if (!replicaIds.containsAll(lastKnownEligibleLeaderReplicaIds)) {
            throw new IllegalArgumentException(
                    "lastKnownEligibleLeaderReplicaIds must be a subset of replicaIds");
        }
        if (leaderId != null && !replicaIds.contains(leaderId)) {
            throw new IllegalArgumentException("leaderId must be a replica");
        }
    }

    private static void requireBrokerIds(Set<Integer> brokerIds, String fieldName) {
        if (brokerIds.stream().anyMatch(id -> id == null || id < 0)) {
            throw new IllegalArgumentException(fieldName + " must contain non-negative broker IDs");
        }
    }
}
