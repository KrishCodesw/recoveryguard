package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Immutable evidence returned by Kafka Admin.listPartitionReassignments.
 *
 * <p>An empty reassignment map with {@link CollectionStatus#COLLECTED} is a
 * valid observation that Kafka reported no active reassignments. Non-collected
 * statuses leave the reassignment map null so unknown state is never mistaken
 * for an empty, healthy map.</p>
 */
public record ReassignmentEvidence(
        Instant observedAt,
        CollectionStatus status,
        Map<PartitionRef, ReplicaReassignment> reassignments,
        String detail
) {
    public enum CollectionStatus {
        COLLECTED,
        UNSUPPORTED,
        UNAVAILABLE,
        ERROR
    }

    /** One in-progress reassignment as reported by Kafka. */
    public record ReplicaReassignment(
            Set<Integer> replicas,
            Set<Integer> addingReplicas,
            Set<Integer> removingReplicas
    ) {
        public ReplicaReassignment {
            if (replicas == null || addingReplicas == null || removingReplicas == null) {
                throw new IllegalArgumentException("reassignment replica sets are required");
            }
            replicas = Set.copyOf(replicas);
            addingReplicas = Set.copyOf(addingReplicas);
            removingReplicas = Set.copyOf(removingReplicas);
            requireBrokerIds(replicas, "replicas");
            requireBrokerIds(addingReplicas, "addingReplicas");
            requireBrokerIds(removingReplicas, "removingReplicas");
            if (!replicas.containsAll(addingReplicas) || !replicas.containsAll(removingReplicas)) {
                throw new IllegalArgumentException(
                        "adding and removing replicas must be part of the target replica set");
            }
            if (addingReplicas.stream().anyMatch(removingReplicas::contains)) {
                throw new IllegalArgumentException(
                        "a replica cannot be both adding and removing during reassignment");
            }
            if (addingReplicas.isEmpty() && removingReplicas.isEmpty()) {
                throw new IllegalArgumentException(
                        "reported reassignment must add or remove at least one replica");
            }
        }

        private static void requireBrokerIds(Set<Integer> ids, String field) {
            if (ids.stream().anyMatch(id -> id == null || id < 0)) {
                throw new IllegalArgumentException(field + " must contain non-negative broker IDs");
            }
        }
    }

    public ReassignmentEvidence {
        Objects.requireNonNull(observedAt, "observedAt is required");
        Objects.requireNonNull(status, "status is required");
        if (detail != null && detail.isBlank()) {
            throw new IllegalArgumentException("detail cannot be blank");
        }
        if (status == CollectionStatus.COLLECTED) {
            if (reassignments == null) {
                throw new IllegalArgumentException(
                        "collected reassignment evidence requires reassignments");
            }
            if (detail != null) {
                throw new IllegalArgumentException("collected reassignment evidence cannot have an error detail");
            }
            TreeMap<PartitionRef, ReplicaReassignment> sorted = new TreeMap<>(
                    java.util.Comparator.comparing(PartitionRef::topic)
                            .thenComparingInt(PartitionRef::partition));
            for (Map.Entry<PartitionRef, ReplicaReassignment> entry : reassignments.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null) {
                    throw new IllegalArgumentException("reassignments cannot contain null entries");
                }
                sorted.put(entry.getKey(), entry.getValue());
            }
            reassignments = Collections.unmodifiableMap(sorted);
        } else {
            if (detail == null) {
                throw new IllegalArgumentException("non-collected reassignment evidence requires a detail");
            }
            if (reassignments != null) {
                throw new IllegalArgumentException(
                        "non-collected reassignment evidence cannot contain reassignment values");
            }
        }
    }

    public static ReassignmentEvidence collected(
            Instant observedAt, Map<PartitionRef, ReplicaReassignment> reassignments) {
        return new ReassignmentEvidence(observedAt, CollectionStatus.COLLECTED, reassignments, null);
    }

    public static ReassignmentEvidence unsupported(Instant observedAt, String detail) {
        return new ReassignmentEvidence(observedAt, CollectionStatus.UNSUPPORTED, null, detail);
    }

    public static ReassignmentEvidence unavailable(Instant observedAt, String detail) {
        return new ReassignmentEvidence(observedAt, CollectionStatus.UNAVAILABLE, null, detail);
    }

    public static ReassignmentEvidence error(Instant observedAt, String detail) {
        return new ReassignmentEvidence(observedAt, CollectionStatus.ERROR, null, detail);
    }
}
