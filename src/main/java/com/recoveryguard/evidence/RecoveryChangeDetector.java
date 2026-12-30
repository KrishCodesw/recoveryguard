package com.recoveryguard.evidence;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Compares two immutable Kafka metadata snapshots and emits observed changes.
 * Changes outside the classified broker, leader, and ISR detectors are retained
 * as UNCLASSIFIED_CHANGE events. The timeline retains both source snapshots.
 */
public final class RecoveryChangeDetector {

    public List<RecoveryEvent> detect(
            ClusterMetadataSnapshot previous,
            ClusterMetadataSnapshot current) {

        Objects.requireNonNull(previous, "previous snapshot is required");
        Objects.requireNonNull(current, "current snapshot is required");

        if (!previous.clusterId().equals(current.clusterId())) {
            throw new IllegalArgumentException("snapshots must belong to the same cluster");
        }
        if (current.observedAt().isBefore(previous.observedAt())) {
            throw new IllegalArgumentException("current snapshot cannot be older than previous snapshot");
        }

        List<RecoveryEvent> events = new ArrayList<>();
        detectBrokerChanges(previous, current, events);
        detectPartitionChanges(previous, current, events);
        detectQuorumChanges(previous, current, events);
        detectUnclassifiedChanges(previous, current, events);
        return List.copyOf(events);
    }

    private static void detectBrokerChanges(
            ClusterMetadataSnapshot previous,
            ClusterMetadataSnapshot current,
            List<RecoveryEvent> events) {
        Set<Integer> unavailable = new HashSet<>(previous.brokerIds());
        unavailable.removeAll(current.brokerIds());
        Set<Integer> available = new HashSet<>(current.brokerIds());
        available.removeAll(previous.brokerIds());

        unavailable.stream().sorted().forEach(brokerId ->
                events.add(event(current, RecoverySignal.BROKER_UNAVAILABLE,
                        partitionsAssignedTo(previous, current, brokerId), Set.of(brokerId))));
        available.stream().sorted().forEach(brokerId ->
                events.add(event(current, RecoverySignal.BROKER_AVAILABLE,
                        partitionsAssignedTo(previous, current, brokerId), Set.of(brokerId))));
    }

    private static void detectPartitionChanges(
            ClusterMetadataSnapshot previous,
            ClusterMetadataSnapshot current,
            List<RecoveryEvent> events) {
        List<PartitionRef> commonPartitions = previous.partitions().keySet().stream()
                .filter(current.partitions()::containsKey)
                .sorted(Comparator.comparing(PartitionRef::topic)
                        .thenComparingInt(PartitionRef::partition))
                .toList();

        for (PartitionRef partition : commonPartitions) {
            PartitionMetadataSnapshot before = previous.partitions().get(partition);
            PartitionMetadataSnapshot after = current.partitions().get(partition);
            if (!Objects.equals(before.leaderId(), after.leaderId())) {
                events.add(event(current, RecoverySignal.LEADER_CHANGED,
                        Set.of(partition), changedLeaderIds(before.leaderId(), after.leaderId())));
            }
            if (!before.isrIds().equals(after.isrIds())) {
                events.add(event(current, RecoverySignal.ISR_CHANGED,
                        Set.of(partition), symmetricDifference(before.isrIds(), after.isrIds())));
            }
        }
    }

    private static void detectQuorumChanges(
            ClusterMetadataSnapshot previous,
            ClusterMetadataSnapshot current,
            List<RecoveryEvent> events) {
        MetadataQuorumEvidence before = previous.metadataQuorumEvidence();
        MetadataQuorumEvidence after = current.metadataQuorumEvidence();
        if (before.status() != MetadataQuorumEvidence.CollectionStatus.COLLECTED
                || after.status() != MetadataQuorumEvidence.CollectionStatus.COLLECTED) {
            return;
        }

        if (!Objects.equals(before.leaderId(), after.leaderId())
                && (before.leaderId() != null || after.leaderId() != null)) {
            events.add(event(current, RecoverySignal.QUORUM_LEADER_CHANGED,
                    Set.of(), changedLeaderIds(before.leaderId(), after.leaderId())));
        }

        Set<Integer> beforeVoters = before.voters().stream()
                .map(QuorumReplicaEvidence::replicaId)
                .collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
        Set<Integer> afterVoters = after.voters().stream()
                .map(QuorumReplicaEvidence::replicaId)
                .collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
        if (!beforeVoters.equals(afterVoters)) {
            events.add(event(current, RecoverySignal.QUORUM_VOTERS_CHANGED,
                    Set.of(), symmetricDifference(beforeVoters, afterVoters)));
        }

        Map<Integer, Long> beforeLag = before.voters().stream()
                .filter(replica -> replica.lagBehindLeader() != null)
                .collect(java.util.stream.Collectors.toMap(
                        QuorumReplicaEvidence::replicaId, QuorumReplicaEvidence::lagBehindLeader));
        Map<Integer, Long> afterLag = after.voters().stream()
                .filter(replica -> replica.lagBehindLeader() != null)
                .collect(java.util.stream.Collectors.toMap(
                        QuorumReplicaEvidence::replicaId, QuorumReplicaEvidence::lagBehindLeader));
        beforeLag.forEach((replicaId, previousLag) -> {
            Long currentLag = afterLag.get(replicaId);
            if (currentLag != null && !previousLag.equals(currentLag)) {
                events.add(event(current, RecoverySignal.QUORUM_REPLICA_LAG_CHANGED,
                        Set.of(), Set.of(replicaId)));
            }
        });
    }

    private static void detectUnclassifiedChanges(
            ClusterMetadataSnapshot previous,
            ClusterMetadataSnapshot current,
            List<RecoveryEvent> events) {
        Set<PartitionRef> changedPartitions = new LinkedHashSet<>();
        Set<PartitionRef> allPartitions = new LinkedHashSet<>(previous.partitions().keySet());
        allPartitions.addAll(current.partitions().keySet());

        for (PartitionRef partition : allPartitions) {
            PartitionMetadataSnapshot before = previous.partitions().get(partition);
            PartitionMetadataSnapshot after = current.partitions().get(partition);
            if (before == null || after == null
                    || !before.replicaIds().equals(after.replicaIds())
                    || !before.eligibleLeaderReplicaIds().equals(after.eligibleLeaderReplicaIds())
                    || !before.lastKnownEligibleLeaderReplicaIds()
                            .equals(after.lastKnownEligibleLeaderReplicaIds())) {
                changedPartitions.add(partition);
            }
        }

        Set<Integer> changedBrokers = new LinkedHashSet<>();
        Set<Integer> allBrokers = new LinkedHashSet<>(previous.brokerRacks().keySet());
        allBrokers.addAll(current.brokerRacks().keySet());
        for (Integer brokerId : allBrokers) {
            if (!Objects.equals(previous.brokerRacks().get(brokerId), current.brokerRacks().get(brokerId))) {
                changedBrokers.add(brokerId);
            }
        }

        boolean featureChanged = featureMetadataChanged(
                previous.featureMetadataEvidence(), current.featureMetadataEvidence());
        if (!changedPartitions.isEmpty() || !changedBrokers.isEmpty() || featureChanged) {
            events.add(event(current, RecoverySignal.UNCLASSIFIED_CHANGE,
                    changedPartitions, changedBrokers));
        }
    }

    private record FeatureVersionRange(Short minVersion, Short maxVersion) {
    }

    private static boolean featureMetadataChanged(
            FeatureMetadataEvidence before, FeatureMetadataEvidence after) {
        if (before.status() != after.status()) {
            return true;
        }
        if (before.status() != FeatureMetadataEvidence.CollectionStatus.COLLECTED) {
            return false;
        }

        // Finalized feature levels and their epoch are cluster-wide evidence.
        // The epoch advances when Kafka applies a finalized-feature metadata delta.
        // It can reveal an update that occurred and reverted between these snapshots.
        if (!finalizedFeatureRanges(before).equals(finalizedFeatureRanges(after))
                || !Objects.equals(before.finalizedFeaturesEpoch(), after.finalizedFeaturesEpoch())) {
            return true;
        }

        // Supported ranges belong to one responding broker. The Admin API's automatic
        // node selection does not expose that broker ID, so compare them only when both
        // observations identify the same known source node.
        return before.sourceNodeId() != null
                && before.sourceNodeId().equals(after.sourceNodeId())
                && !supportedFeatureRanges(before).equals(supportedFeatureRanges(after));
    }

    private static Map<String, FeatureVersionRange> finalizedFeatureRanges(
            FeatureMetadataEvidence evidence) {
        return evidence.features().entrySet().stream()
                .filter(entry -> entry.getValue().finalizedMinVersionLevel() != null)
                .collect(java.util.stream.Collectors.toUnmodifiableMap(
                        Map.Entry::getKey,
                        entry -> new FeatureVersionRange(
                                entry.getValue().finalizedMinVersionLevel(),
                                entry.getValue().finalizedMaxVersionLevel())));
    }

    private static Map<String, FeatureVersionRange> supportedFeatureRanges(
            FeatureMetadataEvidence evidence) {
        return evidence.features().entrySet().stream()
                .filter(entry -> entry.getValue().supportedMinVersion() != null)
                .collect(java.util.stream.Collectors.toUnmodifiableMap(
                        Map.Entry::getKey,
                        entry -> new FeatureVersionRange(
                                entry.getValue().supportedMinVersion(),
                                entry.getValue().supportedMaxVersion())));
    }

    private static Set<PartitionRef> partitionsAssignedTo(
            ClusterMetadataSnapshot previous,
            ClusterMetadataSnapshot current,
            int brokerId) {
        Set<PartitionRef> affected = new LinkedHashSet<>();
        collectAssignedPartitions(previous, brokerId, affected);
        collectAssignedPartitions(current, brokerId, affected);
        return Set.copyOf(affected);
    }

    private static void collectAssignedPartitions(
            ClusterMetadataSnapshot snapshot, int brokerId, Set<PartitionRef> affected) {
        snapshot.partitions().forEach((partition, metadata) -> {
            if (metadata.replicaIds().contains(brokerId)) affected.add(partition);
        });
    }

    private static Set<Integer> changedLeaderIds(Integer before, Integer after) {
        Set<Integer> changed = new LinkedHashSet<>();
        if (before != null) changed.add(before);
        if (after != null) changed.add(after);
        return Set.copyOf(changed);
    }

    private static Set<Integer> symmetricDifference(Set<Integer> before, Set<Integer> after) {
        Set<Integer> changed = new LinkedHashSet<>(before);
        for (Integer brokerId : after) {
            if (!changed.add(brokerId)) changed.remove(brokerId);
        }
        return Set.copyOf(changed);
    }

    private static RecoveryEvent event(
            ClusterMetadataSnapshot snapshot, RecoverySignal signal,
            Set<PartitionRef> partitions, Set<Integer> brokers) {
        return new RecoveryEvent(UUID.randomUUID(), snapshot.clusterId(),
                snapshot.observedAt(), signal, partitions, brokers);
    }
}
