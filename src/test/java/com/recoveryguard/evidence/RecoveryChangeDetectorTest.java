package com.recoveryguard.evidence;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class RecoveryChangeDetectorTest {

    private final RecoveryChangeDetector detector = new RecoveryChangeDetector();
    private final Instant beforeTime = Instant.parse("2026-01-01T10:00:00Z");
    private final Instant afterTime = Instant.parse("2026-01-01T10:00:10Z");
    private final PartitionRef orders0 = new PartitionRef("orders", 0);

    @Test
    void detectsBrokerUnavailableAndAvailable() {
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1))));
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 3),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1))));

        var events = detector.detect(before, after);

        assertEquals(2, events.size());
        assertEquals(RecoverySignal.BROKER_UNAVAILABLE, events.get(0).signal());
        assertEquals(Set.of(2), events.get(0).affectedBrokerIds());
        assertEquals(Set.of(orders0), events.get(0).affectedPartitions());
        assertEquals(RecoverySignal.BROKER_AVAILABLE, events.get(1).signal());
        assertEquals(Set.of(3), events.get(1).affectedBrokerIds());
    }

    @Test
    void detectsLeaderChangeAndNamesOldAndNewLeaders() {
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1, 2))));
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 2),
                Map.of(orders0, partition(2, Set.of(1, 2), Set.of(1, 2))));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.LEADER_CHANGED, events.get(0).signal());
        assertEquals(Set.of(1, 2), events.get(0).affectedBrokerIds());
        assertEquals(Set.of(orders0), events.get(0).affectedPartitions());
    }

    @Test
    void detectsIsrMembershipChange() {
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2, 3),
                Map.of(orders0, partition(1, Set.of(1, 2, 3), Set.of(1, 2))));
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 2, 3),
                Map.of(orders0, partition(1, Set.of(1, 2, 3), Set.of(1, 3))));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.ISR_CHANGED, events.get(0).signal());
        assertEquals(Set.of(2, 3), events.get(0).affectedBrokerIds());
    }

    @Test
    void detectsKRaftVoterLagIncreaseDuringQuorumRecovery() {
        ClusterMetadataSnapshot before = quorumSnapshot(beforeTime,
                Map.of(1, 0L, 2, 0L, 3, 0L));
        ClusterMetadataSnapshot after = quorumSnapshot(afterTime,
                Map.of(1, 0L, 2, 0L, 3, 2L));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.QUORUM_REPLICA_LAG_CHANGED, events.get(0).signal());
        assertEquals(Set.of(3), events.get(0).affectedBrokerIds());
        assertTrue(events.get(0).affectedPartitions().isEmpty());
    }

    @Test
    void detectsKRaftVoterLagRecovery() {
        ClusterMetadataSnapshot before = quorumSnapshot(beforeTime,
                Map.of(1, 0L, 2, 0L, 3, 2L));
        ClusterMetadataSnapshot after = quorumSnapshot(afterTime,
                Map.of(1, 0L, 2, 0L, 3, 0L));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.QUORUM_REPLICA_LAG_CHANGED, events.get(0).signal());
        assertEquals(Set.of(3), events.get(0).affectedBrokerIds());
    }

    @Test
    void doesNotInferVoterLagWhenEitherObservationHasUnknownLag() {
        ClusterMetadataSnapshot before = quorumSnapshot(beforeTime,
                Map.of(1, 0L, 2, 0L, 3, 0L));
        List<QuorumReplicaEvidence> voters = List.of(
                new QuorumReplicaEvidence(1, "dir-1", 100L, 0L, null, null),
                new QuorumReplicaEvidence(2, "dir-2", 100L, 0L, null, null),
                new QuorumReplicaEvidence(3, "dir-3", null, null, null, null));
        MetadataQuorumEvidence quorum = new MetadataQuorumEvidence(afterTime,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                1, 7L, 100L, voters, List.of(), null);
        ClusterMetadataSnapshot after = new ClusterMetadataSnapshot("cluster-1", afterTime,
                Set.of(1, 2, 3), Map.of(), Map.of(),
                FeatureMetadataEvidence.unavailable(afterTime, "feature metadata not requested"), quorum);

        assertTrue(detector.detect(before, after).isEmpty());
    }

    @Test
    void returnsNoEventsWhenMetadataIsUnchanged() {
        var metadata = Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1, 2)));
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2), metadata);
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 2), metadata);

        assertTrue(detector.detect(before, after).isEmpty());
    }

    @Test
    void doesNotTreatNewOrDeletedPartitionsAsStateTransitions() {
        PartitionRef newPartition = new PartitionRef("orders", 1);
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1, 2))));
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 2),
                Map.of(newPartition, partition(2, Set.of(1, 2), Set.of(1, 2))));

        var events = detector.detect(before, after);
        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
        assertEquals(Set.of(orders0, newPartition), events.get(0).affectedPartitions());
    }

    @Test
    void rejectsSnapshotsFromDifferentClusters() {
        ClusterMetadataSnapshot before = snapshot("cluster-a", beforeTime, Set.of(1), Map.of());
        ClusterMetadataSnapshot after = snapshot("cluster-b", afterTime, Set.of(1), Map.of());

        assertThrows(IllegalArgumentException.class, () -> detector.detect(before, after));
    }

    @Test
    void rejectsOlderCurrentSnapshot() {
        ClusterMetadataSnapshot before = snapshot(afterTime, Set.of(1), Map.of());
        ClusterMetadataSnapshot after = snapshot(beforeTime, Set.of(1), Map.of());

        assertThrows(IllegalArgumentException.class, () -> detector.detect(before, after));
    }

    @Test
    void detectsTransitionFromLeaderToNoLeader() {
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1, 2))));
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 2),
                Map.of(orders0, partition(null, Set.of(1, 2), Set.of(1, 2))));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.LEADER_CHANGED, events.get(0).signal());
        assertEquals(Set.of(1), events.get(0).affectedBrokerIds());
    }

    @Test
    void detectsReplicaAssignmentChangeAsUnclassified() {
        ClusterMetadataSnapshot before = snapshot(beforeTime, Set.of(1, 2, 3),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1))));
        ClusterMetadataSnapshot after = snapshot(afterTime, Set.of(1, 2, 3),
                Map.of(orders0, partition(1, Set.of(1, 3), Set.of(1))));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
        assertEquals(Set.of(orders0), events.get(0).affectedPartitions());
    }

    @Test
    void detectsRackAndFeatureEvidenceChangesAsUnclassified() {
        var before = new ClusterMetadataSnapshot("cluster-1", beforeTime, Set.of(1, 2),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1, 2))),
                Map.of(1, "rack-a"));
        var after = new ClusterMetadataSnapshot("cluster-1", afterTime, Set.of(1, 2),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1, 2))),
                Map.of(1, "rack-b"));

        var events = detector.detect(before, after);

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
        assertEquals(Set.of(1), events.get(0).affectedBrokerIds());
    }

    @Test
    void acceptsCollectedFeatureEvidenceWhenKafkaDoesNotExposeTheSourceNode() {
        FeatureMetadataEvidence evidence = new FeatureMetadataEvidence(beforeTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);

        assertNull(evidence.sourceNodeId());
        assertEquals(FeatureMetadataEvidence.CollectionStatus.COLLECTED, evidence.status());
    }

    @Test
    void detectsFinalizedFeatureLevelChangesAsUnclassified() {
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);
        FeatureMetadataEvidence afterFeatures = new FeatureMetadataEvidence(afterTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 3, (short) 1, (short) 2)), 8L, null);

        var events = detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures));

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
    }

    @Test
    void ignoresSupportedFeatureRangeChangesWhenAutomaticSourceNodeIsUnknown() {
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);
        FeatureMetadataEvidence afterFeatures = new FeatureMetadataEvidence(afterTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 3, (short) 1, (short) 1)), 8L, null);

        assertTrue(detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures)).isEmpty());
    }

    @Test
    void ignoresSupportedFeatureRangeChangesWhenSourceNodeChanges() {
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, 1,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);
        FeatureMetadataEvidence afterFeatures = new FeatureMetadataEvidence(afterTime, 2,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 3, (short) 1, (short) 1)), 8L, null);

        assertTrue(detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures)).isEmpty());
    }

    @Test
    void detectsSupportedFeatureRangeChangesFromTheSameKnownSourceNode() {
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, 1,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);
        FeatureMetadataEvidence afterFeatures = new FeatureMetadataEvidence(afterTime, 1,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 3, (short) 1, (short) 1)), 8L, null);

        var events = detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures));

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
    }

    @Test
    void detectsFinalizedFeatureEpochChangesWhenFeatureValuesAreEqual() {
        Map<String, KafkaFeatureVersionSnapshot> features = Map.of(
                "metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1));
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED, features, 7L, null);
        FeatureMetadataEvidence afterFeatures = new FeatureMetadataEvidence(afterTime, null,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED, features, 8L, null);

        var events = detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures));

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
    }

    @Test
    void detectsFeatureCollectionStatusChangesAsUnclassified() {
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, 1,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED, Map.of(), 7L, null);
        FeatureMetadataEvidence afterFeatures = FeatureMetadataEvidence.unavailable(
                afterTime, "feature metadata is not available");

        var events = detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures));

        assertEquals(1, events.size());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, events.get(0).signal());
    }

    @Test
    void ignoresErrorAndSourceNodeChangesWhenBothCollectionsHaveErrorStatus() {
        FeatureMetadataEvidence beforeFeatures = FeatureMetadataEvidence.error(
                beforeTime, 1, "first feature metadata request failed");
        FeatureMetadataEvidence afterFeatures = FeatureMetadataEvidence.error(
                afterTime, 2, "second feature metadata request failed");

        assertTrue(detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures)).isEmpty());
    }

    @Test
    void ignoresFeatureSourceNodeChangesWhenCollectedValuesAreEqual() {
        FeatureMetadataEvidence beforeFeatures = new FeatureMetadataEvidence(beforeTime, 1,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);
        FeatureMetadataEvidence afterFeatures = new FeatureMetadataEvidence(afterTime, 2,
                FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                Map.of("metadata.version", new KafkaFeatureVersionSnapshot(
                        (short) 1, (short) 2, (short) 1, (short) 1)), 7L, null);

        assertTrue(detector.detect(featureSnapshot(beforeTime, beforeFeatures),
                featureSnapshot(afterTime, afterFeatures)).isEmpty());
    }

    private static ClusterMetadataSnapshot featureSnapshot(
            Instant time, FeatureMetadataEvidence features) {
        return new ClusterMetadataSnapshot("cluster-1", time, Set.of(1, 2), Map.of(), Map.of(),
                features, MetadataQuorumEvidence.unavailable(time, "not collected"));
    }

    private static ClusterMetadataSnapshot quorumSnapshot(
            Instant time, Map<Integer, Long> lagByVoter) {
        List<QuorumReplicaEvidence> voters = lagByVoter.entrySet().stream()
                .map(entry -> new QuorumReplicaEvidence(entry.getKey(), "dir-" + entry.getKey(),
                        100L - entry.getValue(), entry.getValue(), null, null))
                .toList();
        MetadataQuorumEvidence quorum = new MetadataQuorumEvidence(time,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                1, 7L, 100L, voters, List.of(), null);
        return new ClusterMetadataSnapshot("cluster-1", time, Set.of(1, 2, 3), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(time, "feature metadata not requested"),
                quorum);
    }

    private static ClusterMetadataSnapshot snapshot(
            Instant time, Set<Integer> brokers,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions) {
        return snapshot("cluster-1", time, brokers, partitions);
    }

    private static ClusterMetadataSnapshot snapshot(
            String clusterId, Instant time, Set<Integer> brokers,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions) {
        return new ClusterMetadataSnapshot(clusterId, time, brokers, partitions);
    }

    private static PartitionMetadataSnapshot partition(
            Integer leader, Set<Integer> replicas, Set<Integer> isr) {
        return new PartitionMetadataSnapshot(leader, replicas, isr);
    }
}
