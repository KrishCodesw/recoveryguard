package com.recoveryguard.observer;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.QuorumReplicaEvidence;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class KafkaMetadataSnapshotCollectorTest {

    private final Instant observedAt = Instant.parse("2026-01-01T10:00:00Z");

    @Test
    void mapsKafkaMetadataIntoImmutableSnapshot() {
        Node broker1 = new Node(1, "broker-1", 9092, "rack-a");
        Node broker2 = new Node(2, "broker-2", 9092, "rack-b");
        Node broker3 = new Node(3, "broker-3", 9092, "rack-c");
        TopicPartitionInfo partition = new TopicPartitionInfo(
                0, broker2, List.of(broker1, broker2, broker3),
                List.of(broker2, broker3), List.of(broker3), List.of(broker1));
        TopicDescription topic = new TopicDescription("orders", false, List.of(partition));

        ClusterMetadataSnapshot snapshot = KafkaMetadataSnapshotCollector.toSnapshot(
                "cluster-1",
                observedAt,
                List.of(broker1, broker2, broker3),
                Map.of("orders", topic));

        assertEquals("cluster-1", snapshot.clusterId());
        assertEquals(observedAt, snapshot.observedAt());
        assertEquals(Set.of(1, 2, 3), snapshot.brokerIds());

        PartitionMetadataSnapshot metadata =
                snapshot.partitions().get(new PartitionRef("orders", 0));
        assertNotNull(metadata);
        assertEquals(2, metadata.leaderId());
        assertEquals(Set.of(1, 2, 3), metadata.replicaIds());
        assertEquals(Set.of(2, 3), metadata.isrIds());
        assertEquals(Set.of(3), metadata.eligibleLeaderReplicaIds());
        assertEquals(Set.of(1), metadata.lastKnownEligibleLeaderReplicaIds());
        assertEquals(Map.of(1, "rack-a", 2, "rack-b", 3, "rack-c"), snapshot.brokerRacks());
    }

    @Test
    void preservesPartitionWithoutLeader() {
        Node broker1 = new Node(1, "broker-1", 9092);
        Node broker2 = new Node(2, "broker-2", 9092);
        TopicPartitionInfo partition = new TopicPartitionInfo(
                0, null, List.of(broker1, broker2), List.of(broker1));
        TopicDescription topic = new TopicDescription("orders", false, List.of(partition));

        ClusterMetadataSnapshot snapshot = KafkaMetadataSnapshotCollector.toSnapshot(
                "cluster-1", observedAt, List.of(broker1, broker2), Map.of("orders", topic));

        assertNull(snapshot.partitions().get(new PartitionRef("orders", 0)).leaderId());
        assertTrue(snapshot.partitions().get(new PartitionRef("orders", 0))
                .eligibleLeaderReplicaIds().isEmpty());
        assertTrue(snapshot.partitions().get(new PartitionRef("orders", 0))
                .lastKnownEligibleLeaderReplicaIds().isEmpty());
    }

    @Test
    void permitsUnavailableReplicaNotPresentInBrokerList() {
        Node broker1 = new Node(1, "broker-1", 9092);
        Node broker2 = new Node(2, "broker-2", 9092);
        Node unavailableBroker = new Node(3, "broker-3", 9092);
        TopicPartitionInfo partition = new TopicPartitionInfo(
                0, broker1, List.of(broker1, broker2, unavailableBroker), List.of(broker1, broker2));
        TopicDescription topic = new TopicDescription("orders", false, List.of(partition));

        ClusterMetadataSnapshot snapshot = KafkaMetadataSnapshotCollector.toSnapshot(
                "cluster-1", observedAt, List.of(broker1, broker2), Map.of("orders", topic));

        assertEquals(Set.of(1, 2), snapshot.brokerIds());
        assertEquals(Set.of(1, 2, 3),
                snapshot.partitions().get(new PartitionRef("orders", 0)).replicaIds());
        assertTrue(snapshot.partitions().get(new PartitionRef("orders", 0))
                .eligibleLeaderReplicaIds().isEmpty());
    }

    @Test
    void preservesFailedPollAttemptWhenCollectionCannotStart() throws Exception {
        KafkaMetadataSnapshotCollector.PollCollectionResult result =
                new KafkaMetadataSnapshotCollector().collectWithEvidence(
                        new Properties(), 10_000, 0);

        assertNull(result.snapshot());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.FAILED,
                result.attempt().status());
        assertNotNull(result.attempt().error());
        assertTrue(result.attempt().sources().stream().anyMatch(source ->
                source.status() == com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED));
    }

    @Test
    void retriesTransientAdminFailureWithBoundedAttempts() throws Exception {
        AtomicInteger clusterCalls = new AtomicInteger();
        AtomicInteger closeCalls = new AtomicInteger();
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<String> clusterId() {
                if (clusterCalls.incrementAndGet() == 1) throw new DisconnectException("temporary disconnect");
                return KafkaFuture.completedFuture("cluster-1");
            }
            @Override public KafkaFuture<java.util.Collection<Node>> nodes() {
                throw new AuthorizationException("ACL denied");
            }
            @Override public void close(java.time.Duration timeout) { closeCalls.incrementAndGet(); }
        };
        KafkaMetadataSnapshotCollector collector = new KafkaMetadataSnapshotCollector(properties -> fake);

        var result = collector.collectWithEvidence(clientProperties(), 500, 0);

        assertEquals(2, clusterCalls.get());
        assertEquals(1, closeCalls.get());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.PARTIAL,
                result.attempt().status());
        assertTrue(result.attempt().error().contains("AuthorizationException"));
    }

    @Test
    void authorizationFailureFailsFastAndIsRecorded() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<String> clusterId() {
                calls.incrementAndGet();
                throw new AuthorizationException("describe cluster denied");
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertEquals(1, calls.get());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.FAILED,
                result.attempt().status());
        assertTrue(result.attempt().error().contains("AuthorizationException"));
        assertTrue(result.attempt().sources().stream().anyMatch(source ->
                source.status() == com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED
                        && source.detail().contains("AuthorizationException")));
    }

    @Test
    void retriesTimeoutOnlyThreeTimes() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<String> clusterId() {
                calls.incrementAndGet();
                throw new TimeoutException("request timed out");
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertEquals(3, calls.get());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.FAILED,
                result.attempt().status());
        assertTrue(result.attempt().error().contains("TimeoutException"));
    }

    @Test
    void recordsMalformedFirstAdminResponseAsPartialWithoutSnapshot() throws Exception {
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<String> clusterId() {
                return KafkaFuture.completedFuture(null);
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertNull(result.snapshot());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.PARTIAL,
                result.attempt().status());
        assertTrue(result.attempt().error().contains("IllegalArgumentException"));
    }

    @Test
    void marksTopicListSourceFailedWhenTopicNameIsMalformed() throws Exception {
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<Set<String>> topicNames() {
                return KafkaFuture.completedFuture(Set.of(""));
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertNull(result.snapshot());
        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals("topic-list"))
                .findFirst().orElseThrow();
        assertEquals(com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED, source.status());
        assertTrue(source.detail().contains("malformed topic names"));
    }

    @Test
    void marksBrokerSourceFailedWhenBrokerResponseIsMalformed() throws Exception {
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<java.util.Collection<Node>> nodes() {
                return KafkaFuture.completedFuture(List.of());
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertNull(result.snapshot());
        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals("broker-metadata"))
                .findFirst().orElseThrow();
        assertEquals(com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED, source.status());
        assertTrue(source.detail().contains("broker metadata"));
    }

    @Test
    void marksPartitionSourceFailedWhenTopicDescriptionIsIncomplete() throws Exception {
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<Set<String>> topicNames() {
                return KafkaFuture.completedFuture(Set.of("orders"));
            }
            @Override public KafkaFuture<Map<String, TopicDescription>> topicDescriptions(
                    java.util.Collection<String> names) {
                return KafkaFuture.completedFuture(Map.of());
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertNull(result.snapshot());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.PARTIAL,
                result.attempt().status());
        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals("partition-metadata"))
                .findFirst().orElseThrow();
        assertEquals(com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED, source.status());
        assertTrue(source.detail().contains("incomplete topic descriptions"));
    }

    @Test
    void rejectsPartitionIdGapsAndMarksPartitionSourceFailed() throws Exception {
        Node broker = new Node(1, "broker-1", 9092);
        TopicDescription malformedTopic = new TopicDescription("orders", false, List.of(
                new TopicPartitionInfo(0, broker, List.of(broker), List.of(broker)),
                new TopicPartitionInfo(2, broker, List.of(broker), List.of(broker))));
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<Set<String>> topicNames() {
                return KafkaFuture.completedFuture(Set.of("orders"));
            }
            @Override public KafkaFuture<Map<String, TopicDescription>> topicDescriptions(
                    java.util.Collection<String> names) {
                return KafkaFuture.completedFuture(Map.of("orders", malformedTopic));
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertNull(result.snapshot());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.PARTIAL,
                result.attempt().status());
        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals("partition-metadata"))
                .findFirst().orElseThrow();
        assertEquals(com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED, source.status());
        assertTrue(source.detail().contains("missing partition 1"));
    }

    @Test
    void recordsMalformedFeatureResponseAsPartialNotHealthy() throws Exception {
        FakeAdmin fake = new FakeAdmin();
        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertNotNull(result.snapshot());
        assertNull(result.snapshot().featureMetadataEvidence().sourceNodeId(),
                "automatic DescribeFeatures selection must not invent a source node ID");
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.PARTIAL,
                result.attempt().status());
        assertTrue(result.attempt().sources().stream().anyMatch(source ->
                source.source().equals("feature-metadata")
                        && source.status() == com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED));
    }

    @Test
    void preservesFeatureRequestDurationAfterTransientRetryFailure() throws Exception {
        AtomicInteger featureCalls = new AtomicInteger();
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<org.apache.kafka.clients.admin.FeatureMetadata> featureMetadata() {
                if (featureCalls.incrementAndGet() == 1) {
                    throw new DisconnectException("temporary feature request disconnect");
                }
                return KafkaFuture.completedFuture(null);
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);

        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals("feature-metadata"))
                .findFirst().orElseThrow();
        assertEquals(2, featureCalls.get());
        assertEquals(com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED, source.status());
        assertNotNull(source.startedAt());
        assertNotNull(source.completedAt());
        assertTrue(java.time.Duration.between(source.startedAt(), source.completedAt()).toMillis() >= 90,
                "feature source timing must include the retry backoff");
    }

    @Test
    void overallDeadlineStopsBeforeStartingAnotherAdminRequest() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<java.time.Duration> closeTimeout = new AtomicReference<>();
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<String> clusterId() {
                calls.incrementAndGet();
                return KafkaFuture.completedFuture("cluster-1");
            }
            @Override public void close(java.time.Duration timeout) { closeTimeout.set(timeout); }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0, System.nanoTime() - 1);

        assertEquals(0, calls.get());
        assertEquals(java.time.Duration.ZERO, closeTimeout.get());
        assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.FAILED,
                result.attempt().status());
        assertTrue(result.attempt().error().contains("deadline"));
    }

    @Test
    void interruptionIsRecordedAndRestoresInterruptFlag() throws Exception {
        Thread.currentThread().interrupt();
        try {
            var result = new KafkaMetadataSnapshotCollector(properties -> new FakeAdmin())
                    .collectWithEvidence(clientProperties(), 500, 0);
            assertEquals(com.recoveryguard.evidence.ObservationPollAttempt.Status.FAILED,
                    result.attempt().status());
            assertTrue(result.attempt().error().contains("interrupted"));
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void collectsQuorumLeaderVotersObserversHighWatermarkAndReplicaLag() throws Exception {
        MockAdminClient mock = new MockAdminClient();
        mock.response = collectedQuorum(observedAt);

        var result = new KafkaMetadataSnapshotCollector(properties -> mock)
                .collectWithEvidence(clientProperties(), 500, 0);

        MetadataQuorumEvidence evidence = result.snapshot().metadataQuorumEvidence();
        assertEquals(MetadataQuorumEvidence.CollectionStatus.COLLECTED, evidence.status());
        assertEquals(1, evidence.leaderId());
        assertEquals(4L, evidence.leaderEpoch());
        assertEquals(95L, evidence.highWatermark());
        assertEquals(List.of(1, 2), evidence.voters().stream()
                .map(QuorumReplicaEvidence::replicaId).toList());
        assertEquals(List.of(3), evidence.observers().stream()
                .map(QuorumReplicaEvidence::replicaId).toList());
        assertEquals(0L, evidence.voters().get(0).lagBehindLeader());
        assertEquals(3L, evidence.voters().get(1).lagBehindLeader());
        assertEquals(20L, evidence.observers().get(0).lagBehindLeader());
        assertSourceStatus(result, com.recoveryguard.evidence.ObservationSourceResult.Status.COMPLETE);
    }

    @Test
    void recordsUnsupportedQuorumApiSeparately() throws Exception {
        MockAdminClient mock = new MockAdminClient();
        mock.failure = new org.apache.kafka.common.errors.UnsupportedVersionException(
                "DescribeQuorum is not supported");

        var result = new KafkaMetadataSnapshotCollector(properties -> mock)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertEquals(MetadataQuorumEvidence.CollectionStatus.UNSUPPORTED,
                result.snapshot().metadataQuorumEvidence().status());
        assertNull(result.snapshot().metadataQuorumEvidence().voters());
        assertNull(result.snapshot().metadataQuorumEvidence().observers());
        assertSourceStatus(result, com.recoveryguard.evidence.ObservationSourceResult.Status.UNSUPPORTED);
        assertTrue(result.snapshot().metadataQuorumEvidence().detail().contains("UnsupportedVersionException"));
    }

    @Test
    void recordsUnavailableQuorumSeparately() throws Exception {
        MockAdminClient mock = new MockAdminClient();
        mock.failure = new org.apache.kafka.common.errors.BrokerNotAvailableException(
                "No broker can serve the quorum request");

        var result = new KafkaMetadataSnapshotCollector(properties -> mock)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertEquals(MetadataQuorumEvidence.CollectionStatus.UNAVAILABLE,
                result.snapshot().metadataQuorumEvidence().status());
        assertNull(result.snapshot().metadataQuorumEvidence().voters());
        assertNull(result.snapshot().metadataQuorumEvidence().observers());
        assertSourceStatus(result, com.recoveryguard.evidence.ObservationSourceResult.Status.UNAVAILABLE);
    }

    @Test
    void recordsQuorumCollectionErrorSeparately() throws Exception {
        MockAdminClient mock = new MockAdminClient();
        mock.failure = new AuthorizationException("Describe quorum denied");

        var result = new KafkaMetadataSnapshotCollector(properties -> mock)
                .collectWithEvidence(clientProperties(), 500, 0);

        assertEquals(MetadataQuorumEvidence.CollectionStatus.ERROR,
                result.snapshot().metadataQuorumEvidence().status());
        assertNull(result.snapshot().metadataQuorumEvidence().voters());
        assertNull(result.snapshot().metadataQuorumEvidence().observers());
        assertSourceStatus(result, com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED);
    }

    @Test
    void recordsNullQuorumResponseAsErrorNotEmptyOrHealthy() throws Exception {
        MockAdminClient mock = new MockAdminClient();
        mock.response = null;

        var result = new KafkaMetadataSnapshotCollector(properties -> mock)
                .collectWithEvidence(clientProperties(), 500, 0);

        var evidence = result.snapshot().metadataQuorumEvidence();
        assertEquals(MetadataQuorumEvidence.CollectionStatus.ERROR, evidence.status());
        assertNull(evidence.voters());
        assertNull(evidence.observers());
        assertNotNull(evidence.detail());
        assertSourceStatus(result, com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED);
    }

    @Test
    void keepsUnknownLeaderAndOffsetsUnavailableInCollectedQuorum() throws Exception {
        MockAdminClient mock = new MockAdminClient();
        mock.response = new MetadataQuorumEvidence(observedAt,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                null, null, null,
                List.of(new QuorumReplicaEvidence(1, null, null, null, null, null)),
                List.of(), null);

        var result = new KafkaMetadataSnapshotCollector(properties -> mock)
                .collectWithEvidence(clientProperties(), 500, 0);

        var evidence = result.snapshot().metadataQuorumEvidence();
        assertEquals(MetadataQuorumEvidence.CollectionStatus.COLLECTED, evidence.status());
        assertNull(evidence.leaderId());
        assertNull(evidence.highWatermark());
        assertNull(evidence.voters().get(0).logEndOffset());
        assertNull(evidence.voters().get(0).lagBehindLeader());
    }

    @Test
    void mapsRawKafkaQuorumValuesIncludingLagAndTimestamps() {
        Uuid leaderDirectory = Uuid.randomUuid();
        Uuid followerDirectory = Uuid.randomUuid();
        QuorumInfo raw = rawQuorum(1, 7L, 120L,
                List.of(
                        rawReplica(1, leaderDirectory, 125L, 5_000L, 4_900L),
                        rawReplica(2, followerDirectory, 122L, 4_950L, 4_800L)),
                List.of(rawReplica(3, Uuid.ZERO_UUID, 100L, -1L, -1L)));

        MetadataQuorumEvidence evidence =
                KafkaMetadataSnapshotCollector.mapMetadataQuorum(raw, observedAt);

        assertEquals(MetadataQuorumEvidence.CollectionStatus.COLLECTED, evidence.status());
        assertEquals(1, evidence.leaderId());
        assertEquals(7L, evidence.leaderEpoch());
        assertEquals(120L, evidence.highWatermark());
        assertEquals(leaderDirectory.toString(), evidence.voters().get(0).directoryId());
        assertEquals(125L, evidence.voters().get(0).logEndOffset());
        assertEquals(0L, evidence.voters().get(0).lagBehindLeader());
        assertEquals(5_000L, evidence.voters().get(0).lastFetchTimestamp());
        assertEquals(4_900L, evidence.voters().get(0).lastCaughtUpTimestamp());
        assertEquals(122L, evidence.voters().get(1).logEndOffset());
        assertEquals(3L, evidence.voters().get(1).lagBehindLeader());
        assertEquals(100L, evidence.observers().get(0).logEndOffset());
        assertEquals(25L, evidence.observers().get(0).lagBehindLeader());
        assertNull(evidence.observers().get(0).directoryId());
        assertNull(evidence.observers().get(0).lastFetchTimestamp());
        assertNull(evidence.observers().get(0).lastCaughtUpTimestamp());
    }

    @Test
    void mapsKafkaUnknownSentinelsToUnavailableValues() {
        QuorumInfo raw = rawQuorum(-1, -1L, -1L,
                List.of(rawReplica(1, Uuid.ZERO_UUID, -1L, -1L, -1L)), List.of());

        MetadataQuorumEvidence evidence =
                KafkaMetadataSnapshotCollector.mapMetadataQuorum(raw, observedAt);

        assertEquals(MetadataQuorumEvidence.CollectionStatus.COLLECTED, evidence.status());
        assertNull(evidence.leaderId());
        assertNull(evidence.leaderEpoch());
        assertNull(evidence.highWatermark());
        assertNull(evidence.voters().get(0).directoryId());
        assertNull(evidence.voters().get(0).logEndOffset());
        assertNull(evidence.voters().get(0).lagBehindLeader());
        assertNull(evidence.voters().get(0).lastFetchTimestamp());
        assertNull(evidence.voters().get(0).lastCaughtUpTimestamp());
    }

    @Test
    void rejectsNullOrStructurallyMalformedRawKafkaQuorumResponses() {
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapMetadataQuorum(null, observedAt));

        QuorumInfo missingLeader = rawQuorum(9, 1L, 1L,
                List.of(rawReplica(1, Uuid.ZERO_UUID, 1L, -1L, -1L)), List.of());
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapMetadataQuorum(missingLeader, observedAt));

        QuorumInfo duplicateVoter = rawQuorum(1, 1L, 1L,
                List.of(rawReplica(1, Uuid.ZERO_UUID, 1L, -1L, -1L),
                        rawReplica(1, Uuid.ZERO_UUID, 1L, -1L, -1L)), List.of());
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapMetadataQuorum(duplicateVoter, observedAt));

        QuorumInfo overlappingObserver = rawQuorum(1, 1L, 1L,
                List.of(rawReplica(1, Uuid.ZERO_UUID, 1L, -1L, -1L)),
                List.of(rawReplica(1, Uuid.ZERO_UUID, 1L, -1L, -1L)));
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapMetadataQuorum(overlappingObserver, observedAt));
    }

    private static QuorumInfo rawQuorum(
            int leaderId, long leaderEpoch, long highWatermark,
            List<QuorumInfo.ReplicaState> voters, List<QuorumInfo.ReplicaState> observers) {
        try {
            var constructor = java.util.Arrays.stream(QuorumInfo.class.getDeclaredConstructors())
                    .filter(candidate -> candidate.getParameterCount() == 6)
                    .findFirst().orElseThrow();
            constructor.setAccessible(true);
            Object[] arguments = new Object[6];
            Class<?>[] types = constructor.getParameterTypes();
            int longIndex = 0;
            int listIndex = 0;
            for (int index = 0; index < types.length; index++) {
                if (types[index] == int.class || types[index] == Integer.class) {
                    arguments[index] = leaderId;
                } else if (types[index] == long.class || types[index] == Long.class) {
                    arguments[index] = longIndex++ == 0 ? leaderEpoch : highWatermark;
                } else if (List.class.isAssignableFrom(types[index])) {
                    arguments[index] = listIndex++ == 0 ? voters : observers;
                } else if (Map.class.isAssignableFrom(types[index])) {
                    arguments[index] = Map.of();
                } else {
                    throw new IllegalStateException("Unexpected QuorumInfo constructor parameter: " + types[index]);
                }
            }
            return (QuorumInfo) constructor.newInstance(arguments);
        } catch (ReflectiveOperationException exception) {
            throw new AssertionError("Could not construct raw Kafka QuorumInfo for mapper test", exception);
        }
    }

    private static QuorumInfo.ReplicaState rawReplica(
            int replicaId, Uuid directoryId, long logEndOffset,
            long lastFetchTimestamp, long lastCaughtUpTimestamp) {
        try {
            var constructor = java.util.Arrays.stream(QuorumInfo.ReplicaState.class.getDeclaredConstructors())
                    .filter(candidate -> candidate.getParameterCount() == 5)
                    .findFirst().orElseThrow();
            constructor.setAccessible(true);
            Object[] arguments = new Object[5];
            Class<?>[] types = constructor.getParameterTypes();
            int longIndex = 0;
            for (int index = 0; index < types.length; index++) {
                if (types[index] == int.class || types[index] == Integer.class) {
                    arguments[index] = replicaId;
                } else if (types[index] == long.class || types[index] == Long.class) {
                    arguments[index] = logEndOffset;
                } else if (types[index] == Uuid.class) {
                    arguments[index] = directoryId;
                } else if (java.util.Optional.class.isAssignableFrom(types[index])) {
                    arguments[index] = directoryId == null || Uuid.ZERO_UUID.equals(directoryId)
                            ? java.util.Optional.empty() : java.util.Optional.of(directoryId);
                } else if (java.util.OptionalLong.class.isAssignableFrom(types[index])) {
                    arguments[index] = java.util.OptionalLong.of(
                            longIndex++ == 0 ? lastFetchTimestamp : lastCaughtUpTimestamp);
                } else {
                    throw new IllegalStateException("Unexpected ReplicaState constructor parameter: " + types[index]);
                }
            }
            return (QuorumInfo.ReplicaState) constructor.newInstance(arguments);
        } catch (ReflectiveOperationException exception) {
            throw new AssertionError("Could not construct raw Kafka ReplicaState for mapper test", exception);
        }
    }

    private void assertSourceStatus(
            KafkaMetadataSnapshotCollector.PollCollectionResult result,
            com.recoveryguard.evidence.ObservationSourceResult.Status expected) {
        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals("quorum-metadata"))
                .findFirst().orElseThrow();
        assertEquals(expected, source.status());
    }

    private static MetadataQuorumEvidence collectedQuorum(Instant observedAt) {
        return new MetadataQuorumEvidence(observedAt,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                1, 4L, 95L,
                List.of(
                        new QuorumReplicaEvidence(2, "dir-2", 97L, 3L, 100L, 90L),
                        new QuorumReplicaEvidence(1, "dir-1", 100L, 0L, null, 100L)),
                List.of(new QuorumReplicaEvidence(3, "dir-3", 80L, 20L, 100L, 70L)),
                null);
    }

    private static Properties clientProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "localhost:9092");
        return properties;
    }

    private static class FakeAdmin implements KafkaMetadataSnapshotCollector.AdminApi {
        @Override public KafkaFuture<String> clusterId() {
            return KafkaFuture.completedFuture("cluster-1");
        }
        @Override public KafkaFuture<java.util.Collection<Node>> nodes() {
            return KafkaFuture.completedFuture(List.of(new Node(1, "broker-1", 9092)));
        }
        @Override public KafkaFuture<Set<String>> topicNames() {
            return KafkaFuture.completedFuture(Set.of());
        }
        @Override public KafkaFuture<Map<String, TopicDescription>> topicDescriptions(
                java.util.Collection<String> names) {
            return KafkaFuture.completedFuture(Map.of());
        }
        @Override public KafkaFuture<org.apache.kafka.clients.admin.FeatureMetadata> featureMetadata() {
            return KafkaFuture.completedFuture(null);
        }
        @Override public KafkaFuture<MetadataQuorumEvidence> metadataQuorum(Instant at) {
            return KafkaFuture.completedFuture(MetadataQuorumEvidence.unsupported(
                    at, "Mock Admin does not provide metadata quorum evidence"));
        }
        @Override public void close(java.time.Duration timeout) { }
    }

    private static final class MockAdminClient extends FakeAdmin {
        private MetadataQuorumEvidence response;
        private RuntimeException failure;

        @Override public KafkaFuture<MetadataQuorumEvidence> metadataQuorum(Instant at) {
            if (failure != null) throw failure;
            if (response == null) return KafkaFuture.completedFuture(null);
            return KafkaFuture.completedFuture(new MetadataQuorumEvidence(
                    at, response.status(), response.leaderId(), response.leaderEpoch(),
                    response.highWatermark(), response.voters(), response.observers(), response.detail()));
        }
    }


    @Test
    void sensitiveKafkaConfigValuesNeverEnterPersistablePollEvidence() throws Exception {
        String secret = "never-persist-this-jaas-password";
        FakeAdmin fake = new FakeAdmin() {
            @Override public KafkaFuture<String> clusterId() {
                throw new DisconnectException(
                        "sasl.jaas.config=module required username=\"alice\" password=\""
                                + secret + "\";");
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> fake)
                .collectWithEvidence(clientProperties(), 500, 0);
        String evidenceText = result.attempt().toString();

        assertFalse(evidenceText.contains(secret));
        assertTrue(evidenceText.contains("<redacted>"));
    }

    @Test
    void rejectsMissingClientProperties() {
        assertThrows(IllegalArgumentException.class,
                () -> new KafkaMetadataSnapshotCollector().collect(null, 10_000));
    }

    @Test
    void rejectsTimeoutOutsideBoundsBeforeConnecting() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "localhost:9092");

        assertThrows(IllegalArgumentException.class,
                () -> new KafkaMetadataSnapshotCollector().collect(properties, 99));
    }
}
