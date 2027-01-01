package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

/**
 * Immutable cluster metadata collected at one point in time.
 *
 * <p>Partition replica assignments can contain broker IDs that are absent
 * from brokerIds. This represents unavailable replicas. brokerRacks contains
 * only rack labels returned by Kafka. A missing entry means that no rack
 * label was available for that broker in this observation.</p>
 */
public record ClusterMetadataSnapshot(
        String clusterId,
        Instant observedAt,
        Set<Integer> brokerIds,
        Map<PartitionRef, PartitionMetadataSnapshot> partitions,
        Map<Integer, String> brokerRacks,
        FeatureMetadataEvidence featureMetadataEvidence,
        MetadataQuorumEvidence metadataQuorumEvidence,
        ReassignmentEvidence reassignmentEvidence,
        ReplicaLogDirectoryEvidence logDirectoryEvidence
) {
    public ClusterMetadataSnapshot(
            String clusterId,
            Instant observedAt,
            Set<Integer> brokerIds,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions,
            Map<Integer, String> brokerRacks,
            FeatureMetadataEvidence featureMetadataEvidence,
            MetadataQuorumEvidence metadataQuorumEvidence
    ) {
        this(clusterId, observedAt, brokerIds, partitions, brokerRacks, featureMetadataEvidence,
                metadataQuorumEvidence,
                ReassignmentEvidence.unavailable(observedAt,
                        "Reassignment evidence was not recorded in this snapshot"),
                ReplicaLogDirectoryEvidence.unavailable(observedAt,
                        "Log-directory evidence was not recorded in this snapshot"));
    }

    public ClusterMetadataSnapshot(
            String clusterId,
            Instant observedAt,
            Set<Integer> brokerIds,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions,
            Map<Integer, String> brokerRacks,
            FeatureMetadataEvidence featureMetadataEvidence
    ) {
        this(clusterId, observedAt, brokerIds, partitions, brokerRacks, featureMetadataEvidence,
                MetadataQuorumEvidence.unavailable(observedAt,
                        "Metadata quorum evidence was not recorded in this snapshot"),
                ReassignmentEvidence.unavailable(observedAt,
                        "Reassignment evidence was not recorded in this snapshot"),
                ReplicaLogDirectoryEvidence.unavailable(observedAt,
                        "Log-directory evidence was not recorded in this snapshot"));
    }
    public ClusterMetadataSnapshot(
            String clusterId,
            Instant observedAt,
            Set<Integer> brokerIds,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions,
            Map<Integer, String> brokerRacks
    ) {
        this(clusterId, observedAt, brokerIds, partitions, brokerRacks,
                FeatureMetadataEvidence.unavailable(observedAt,
                        "Feature metadata was not collected by this snapshot constructor"),
                MetadataQuorumEvidence.unavailable(observedAt,
                        "Metadata quorum evidence was not collected by this snapshot constructor"),
                ReassignmentEvidence.unavailable(observedAt,
                        "Reassignment evidence was not collected by this snapshot constructor"),
                ReplicaLogDirectoryEvidence.unavailable(observedAt,
                        "Log-directory evidence was not collected by this snapshot constructor"));
    }

    public ClusterMetadataSnapshot(
            String clusterId,
            Instant observedAt,
            Set<Integer> brokerIds,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions
    ) {
        this(clusterId, observedAt, brokerIds, partitions, Map.of(),
                FeatureMetadataEvidence.unavailable(observedAt,
                        "Feature metadata was not collected by this snapshot constructor"),
                MetadataQuorumEvidence.unavailable(observedAt,
                        "Metadata quorum evidence was not collected by this snapshot constructor"),
                ReassignmentEvidence.unavailable(observedAt,
                        "Reassignment evidence was not collected by this snapshot constructor"),
                ReplicaLogDirectoryEvidence.unavailable(observedAt,
                        "Log-directory evidence was not collected by this snapshot constructor"));
    }

    public ClusterMetadataSnapshot {
        if (clusterId == null || clusterId.isBlank()) {
            throw new IllegalArgumentException("clusterId cannot be blank");
        }
        if (observedAt == null) {
            throw new IllegalArgumentException("observedAt is required");
        }
        if (brokerIds == null) {
            throw new IllegalArgumentException("brokerIds is required");
        }
        if (partitions == null) {
            throw new IllegalArgumentException("partitions is required");
        }
        if (brokerRacks == null) {
            throw new IllegalArgumentException("brokerRacks is required");
        }
        if (featureMetadataEvidence == null) {
            throw new IllegalArgumentException("featureMetadataEvidence is required");
        }
        if (metadataQuorumEvidence == null) {
            throw new IllegalArgumentException("metadataQuorumEvidence is required");
        }
        if (reassignmentEvidence == null) {
            throw new IllegalArgumentException("reassignmentEvidence is required");
        }
        if (logDirectoryEvidence == null) {
            throw new IllegalArgumentException("logDirectoryEvidence is required");
        }

        brokerIds = Set.copyOf(brokerIds);
        partitions = Map.copyOf(partitions);
        brokerRacks = Map.copyOf(brokerRacks);

        if (brokerIds.stream().anyMatch(id -> id == null || id < 0)) {
            throw new IllegalArgumentException("brokerIds must contain non-negative broker IDs");
        }
        if (partitions.entrySet().stream()
                .anyMatch(entry -> entry.getKey() == null || entry.getValue() == null)) {
            throw new IllegalArgumentException("partitions cannot contain null keys or values");
        }
        if (brokerRacks.entrySet().stream().anyMatch(entry ->
                entry.getKey() == null || entry.getKey() < 0
                        || entry.getValue() == null || entry.getValue().isBlank())) {
            throw new IllegalArgumentException("brokerRacks must contain valid broker IDs and rack labels");
        }
        if (!brokerIds.containsAll(brokerRacks.keySet())) {
            throw new IllegalArgumentException("brokerRacks can only describe brokers in brokerIds");
        }
    }
}
