package com.recoveryguard.evidence;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class RecoveryTimelineReconstructorTest {
    private final RecoveryTimelineReconstructor reconstructor = new RecoveryTimelineReconstructor();
    private final Instant t1 = Instant.parse("2026-01-01T10:00:00Z");
    private final Instant t2 = Instant.parse("2026-01-01T10:00:10Z");
    private final PartitionRef orders0 = new PartitionRef("orders", 0);

    @Test
    void retainsEverySnapshotIncludingSnapshotsWithoutChanges() {
        var first = snapshot(t1, Set.of(1, 2), partition(1, Set.of(1, 2), Set.of(1, 2)));
        var second = snapshot(t2, Set.of(1, 2), partition(1, Set.of(1, 2), Set.of(1, 2)));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(2, timeline.entries().size());
        assertEquals(TimelineEntryType.SNAPSHOT, timeline.entries().get(0).type());
        assertEquals(TimelineEntryType.SNAPSHOT, timeline.entries().get(1).type());
        assertEquals(first, timeline.entries().get(0).snapshot());
        assertEquals(second, timeline.entries().get(1).snapshot());
        assertEquals(List.of(1L, 2L), timeline.entries().stream()
                .map(RecoveryTimelineEntry::sequence).toList());
    }

    @Test
    void reconstructsBrokerAndPartitionEventsInStableOrder() {
        var first = snapshot(t1, Set.of(1, 2),
                partition(1, Set.of(1, 2), Set.of(1, 2)));
        var second = snapshot(t2, Set.of(1),
                partition(1, Set.of(1, 2), Set.of(1)));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(4, timeline.entries().size());
        assertEquals(TimelineEntryType.SNAPSHOT, timeline.entries().get(0).type());
        assertEquals(TimelineEntryType.SNAPSHOT, timeline.entries().get(1).type());
        assertEquals(TimelineEntryType.BROKER_EVENT, timeline.entries().get(2).type());
        assertEquals(RecoverySignal.BROKER_UNAVAILABLE, timeline.entries().get(2).event().signal());
        assertEquals(TimelineEntryType.PARTITION_EVENT, timeline.entries().get(3).type());
        assertEquals(RecoverySignal.ISR_CHANGED, timeline.entries().get(3).event().signal());
        assertEquals(TimelineOrderingConfidence.SAME_OBSERVATION,
                timeline.entries().get(2).orderingConfidence());
        assertTrue(timeline.entries().stream().allMatch(entry -> entry.occurredAt() == null));
    }

    @Test
    void ordersLeaderAndIsrEventsByStableSignalPriority() {
        var first = snapshot(t1, Set.of(1, 2, 3),
                partition(1, Set.of(1, 2, 3), Set.of(1, 2)));
        var second = snapshot(t2, Set.of(1, 2, 3),
                partition(2, Set.of(1, 2, 3), Set.of(1, 3)));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(RecoverySignal.LEADER_CHANGED, timeline.entries().get(2).event().signal());
        assertEquals(RecoverySignal.ISR_CHANGED, timeline.entries().get(3).event().signal());
    }

    @Test
    void marksEventsUnknownWhenObservationsShareTimestamp() {
        var first = snapshot(t1, Set.of(1, 2),
                partition(1, Set.of(1, 2), Set.of(1, 2)));
        var second = snapshot(t1, Set.of(1),
                partition(1, Set.of(1, 2), Set.of(1)));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertTrue(timeline.entries().stream().allMatch(entry ->
                entry.orderingConfidence() == TimelineOrderingConfidence.UNKNOWN_ORDER));
    }

    @Test
    void recordsUnclassifiedChangeAfterBothSourceSnapshots() {
        var first = new ClusterMetadataSnapshot("cluster-1", t1, Set.of(1, 2, 3),
                Map.of(orders0, partition(1, Set.of(1, 2), Set.of(1))));
        var second = new ClusterMetadataSnapshot("cluster-1", t2, Set.of(1, 2, 3),
                Map.of(orders0, partition(1, Set.of(1, 3), Set.of(1))));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(TimelineEntryType.SNAPSHOT, timeline.entries().get(0).type());
        assertEquals(TimelineEntryType.SNAPSHOT, timeline.entries().get(1).type());
        assertEquals(TimelineEntryType.UNCLASSIFIED_CHANGE, timeline.entries().get(2).type());
        assertEquals(RecoverySignal.UNCLASSIFIED_CHANGE, timeline.entries().get(2).event().signal());
        assertEquals(1, timeline.entries().get(2).observationIndex());
        assertEquals(first, timeline.entries().get(0).snapshot());
        assertEquals(second, timeline.entries().get(1).snapshot());
    }

    @Test
    void reconstructsQuorumLeaderAndVoterChangesWithoutCausalClaims() {
        var first = quorumSnapshot(t1, 1, List.of(1, 2));
        var second = quorumSnapshot(t2, 2, List.of(2, 3));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(4, timeline.entries().size());
        assertEquals(TimelineEntryType.QUORUM_EVENT, timeline.entries().get(2).type());
        assertEquals(RecoverySignal.QUORUM_LEADER_CHANGED, timeline.entries().get(2).event().signal());
        assertEquals(Set.of(1, 2), timeline.entries().get(2).event().affectedBrokerIds());
        assertEquals(TimelineEntryType.QUORUM_EVENT, timeline.entries().get(3).type());
        assertEquals(RecoverySignal.QUORUM_VOTERS_CHANGED, timeline.entries().get(3).event().signal());
        assertEquals(Set.of(1, 3), timeline.entries().get(3).event().affectedBrokerIds());
        assertEquals(t2, timeline.entries().get(2).observedAt());
        assertNull(timeline.entries().get(2).occurredAt());
        assertNull(timeline.entries().get(3).occurredAt());
        assertEquals(TimelineOrderingConfidence.SAME_OBSERVATION,
                timeline.entries().get(2).orderingConfidence());
    }

    @Test
    void reconstructsQuorumReplicaLagChangesAsQuorumEvents() {
        var first = quorumLagSnapshot(t1, 0L);
        var second = quorumLagSnapshot(t2, 2L);

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(3, timeline.entries().size());
        assertEquals(TimelineEntryType.QUORUM_EVENT, timeline.entries().get(2).type());
        assertEquals(RecoverySignal.QUORUM_REPLICA_LAG_CHANGED,
                timeline.entries().get(2).event().signal());
        assertEquals(Set.of(3), timeline.entries().get(2).event().affectedBrokerIds());
        assertEquals(t2, timeline.entries().get(2).observedAt());
    }

    @Test
    void recordsTransitionFromKnownQuorumLeaderToNoKnownLeader() {
        var first = quorumSnapshot(t1, 1, List.of(1, 2));
        List<QuorumReplicaEvidence> voters = List.of(
                new QuorumReplicaEvidence(1, "dir-1", 100L, null, null, null),
                new QuorumReplicaEvidence(2, "dir-2", 100L, null, null, null));
        MetadataQuorumEvidence noLeader = new MetadataQuorumEvidence(t2,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                null, 8L, 100L, voters, List.of(), null);
        var second = new ClusterMetadataSnapshot("cluster-1", t2, Set.of(1, 2, 3), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(t2, "feature metadata not requested"), noLeader);

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(3, timeline.entries().size());
        assertEquals(RecoverySignal.QUORUM_LEADER_CHANGED, timeline.entries().get(2).event().signal());
        assertEquals(Set.of(1), timeline.entries().get(2).event().affectedBrokerIds());
    }

    @Test
    void doesNotInferQuorumChangesAcrossUnavailableEvidence() {
        var first = quorumSnapshot(t1, 1, List.of(1, 2));
        var second = new ClusterMetadataSnapshot("cluster-1", t2, Set.of(1, 2, 3), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(t2, "feature metadata not requested"),
                MetadataQuorumEvidence.unavailable(t2, "quorum API unavailable"));

        RecoveryTimeline timeline = reconstructor.reconstruct(List.of(first, second));

        assertEquals(2, timeline.entries().size());
        assertTrue(timeline.entries().stream().noneMatch(entry -> entry.event() != null));
    }

    private ClusterMetadataSnapshot quorumLagSnapshot(Instant time, long thirdLag) {
        List<QuorumReplicaEvidence> voters = List.of(
                new QuorumReplicaEvidence(1, "dir-1", 100L, 0L, null, null),
                new QuorumReplicaEvidence(2, "dir-2", 100L, 0L, null, null),
                new QuorumReplicaEvidence(3, "dir-3", 100L - thirdLag, thirdLag, null, null));
        MetadataQuorumEvidence quorum = new MetadataQuorumEvidence(time,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                1, 7L, 100L, voters, List.of(), null);
        return new ClusterMetadataSnapshot("cluster-1", time, Set.of(1, 2, 3), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(time, "feature metadata not requested"),
                quorum);
    }

    private ClusterMetadataSnapshot quorumSnapshot(Instant time, int leaderId, List<Integer> voterIds) {
        List<QuorumReplicaEvidence> voters = voterIds.stream()
                .map(id -> new QuorumReplicaEvidence(id, "dir-" + id, 100L, 0L, null, null))
                .toList();
        MetadataQuorumEvidence quorum = new MetadataQuorumEvidence(time,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                leaderId, 7L, 100L, voters, List.of(), null);
        return new ClusterMetadataSnapshot("cluster-1", time, Set.of(1, 2, 3), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(time, "feature metadata not requested"),
                quorum);
    }

    @Test
    void rejectsEmptyInput() {
        assertThrows(IllegalArgumentException.class, () -> reconstructor.reconstruct(List.of()));
    }

    @Test
    void rejectsSnapshotsFromDifferentClusters() {
        var first = snapshotWithPartitions("cluster-a", t1, Set.of(1), Map.of());
        var second = snapshotWithPartitions("cluster-b", t2, Set.of(1), Map.of());

        assertThrows(IllegalArgumentException.class,
                () -> reconstructor.reconstruct(List.of(first, second)));
    }

    @Test
    void rejectsSnapshotsThatMoveBackwardsInTime() {
        var first = snapshotWithPartitions("cluster-1", t2, Set.of(1), Map.of());
        var second = snapshotWithPartitions("cluster-1", t1, Set.of(1), Map.of());

        assertThrows(IllegalArgumentException.class,
                () -> reconstructor.reconstruct(List.of(first, second)));
    }

    private ClusterMetadataSnapshot snapshot(
            Instant time, Set<Integer> brokers, PartitionMetadataSnapshot partition) {
        return snapshotWithPartitions("cluster-1", time, brokers, Map.of(orders0, partition));
    }

    private static ClusterMetadataSnapshot snapshotWithPartitions(
            String clusterId, Instant time, Set<Integer> brokers,
            Map<PartitionRef, PartitionMetadataSnapshot> partitions) {
        return new ClusterMetadataSnapshot(clusterId, time, brokers, partitions);
    }

    private static PartitionMetadataSnapshot partition(
            Integer leader, Set<Integer> replicas, Set<Integer> isr) {
        return new PartitionMetadataSnapshot(leader, replicas, isr);
    }
}
