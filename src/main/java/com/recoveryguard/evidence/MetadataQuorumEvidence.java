package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Immutable evidence returned by Kafka Admin.describeMetadataQuorum. */
public record MetadataQuorumEvidence(
        Instant observedAt,
        CollectionStatus status,
        Integer leaderId,
        Long leaderEpoch,
        Long highWatermark,
        List<QuorumReplicaEvidence> voters,
        List<QuorumReplicaEvidence> observers,
        String detail
) {
    public enum CollectionStatus {
        COLLECTED,
        UNSUPPORTED,
        UNAVAILABLE,
        ERROR
    }

    public MetadataQuorumEvidence {
        Objects.requireNonNull(observedAt, "observedAt is required");
        Objects.requireNonNull(status, "status is required");
        if (detail != null && detail.isBlank()) {
            throw new IllegalArgumentException("detail cannot be blank");
        }
        if (status == CollectionStatus.COLLECTED) {
            Objects.requireNonNull(voters, "collected quorum evidence requires voters");
            Objects.requireNonNull(observers, "collected quorum evidence requires observers");
            voters = voters.stream().sorted(Comparator.comparingInt(QuorumReplicaEvidence::replicaId)).toList();
            observers = observers.stream().sorted(Comparator.comparingInt(QuorumReplicaEvidence::replicaId)).toList();
            if (detail != null) {
                throw new IllegalArgumentException("collected quorum evidence cannot have an error detail");
            }
            if (voters.isEmpty()) {
                throw new IllegalArgumentException("collected quorum evidence must contain voters");
            }
            if (leaderId != null && voters.stream().noneMatch(voter -> voter.replicaId() == leaderId)) {
                throw new IllegalArgumentException("quorum leader must be present in the voter set");
            }
            QuorumReplicaEvidence leader = leaderId == null ? null : voters.stream()
                    .filter(voter -> voter.replicaId() == leaderId)
                    .findFirst().orElseThrow();
            boolean leaderOffsetUnknown = leader == null || leader.logEndOffset() == null;
            if (leaderOffsetUnknown && java.util.stream.Stream.concat(voters.stream(), observers.stream())
                    .anyMatch(replica -> replica.lagBehindLeader() != null)) {
                throw new IllegalArgumentException("replica lag requires a known leader log end offset");
            }
            if (leaderId != null && leaderId < 0 || leaderEpoch != null && leaderEpoch < 0
                    || highWatermark != null && highWatermark < 0) {
                throw new IllegalArgumentException("known quorum values must be non-negative");
            }
            validateUniqueReplicaIds(voters, "voters");
            validateUniqueReplicaIds(observers, "observers");
            Set<Integer> voterIds = new HashSet<>();
            voters.forEach(voter -> voterIds.add(voter.replicaId()));
            if (observers.stream().anyMatch(observer -> voterIds.contains(observer.replicaId()))) {
                throw new IllegalArgumentException("a quorum replica cannot be both a voter and an observer");
            }
        } else {
            if (detail == null) {
                throw new IllegalArgumentException("non-collected quorum evidence requires a detail");
            }
            if (leaderId != null || leaderEpoch != null || highWatermark != null
                    || voters != null || observers != null) {
                throw new IllegalArgumentException("non-collected quorum evidence cannot contain quorum values");
            }
        }
    }

    public static MetadataQuorumEvidence unavailable(Instant observedAt, String detail) {
        return new MetadataQuorumEvidence(observedAt, CollectionStatus.UNAVAILABLE,
                null, null, null, null, null, detail);
    }

    public static MetadataQuorumEvidence unsupported(Instant observedAt, String detail) {
        return new MetadataQuorumEvidence(observedAt, CollectionStatus.UNSUPPORTED,
                null, null, null, List.of(), List.of(), detail);
    }

    public static MetadataQuorumEvidence error(Instant observedAt, String detail) {
        return new MetadataQuorumEvidence(observedAt, CollectionStatus.ERROR,
                null, null, null, List.of(), List.of(), detail);
    }

    private static void validateUniqueReplicaIds(List<QuorumReplicaEvidence> replicas, String label) {
        Set<Integer> ids = new HashSet<>();
        for (QuorumReplicaEvidence replica : replicas) {
            Objects.requireNonNull(replica, label + " cannot contain null");
            if (!ids.add(replica.replicaId())) {
                throw new IllegalArgumentException(label + " contains duplicate replica IDs");
            }
        }
    }
}
