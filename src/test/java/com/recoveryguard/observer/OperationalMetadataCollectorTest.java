package com.recoveryguard.observer;

import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.ObservationSourceResult;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ReassignmentEvidence;
import com.recoveryguard.evidence.ReplicaLogDirectoryEvidence;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class OperationalMetadataCollectorTest {
    private static final Instant OBSERVED_AT = Instant.parse("2027-01-01T10:00:00Z");

    @Test
    void collectsReassignmentAndLogDirectoryEvidenceFromAdminFutures() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public KafkaFuture<Map<TopicPartition, PartitionReassignment>> partitionReassignments() {
                return KafkaFuture.completedFuture(Map.of(
                        new TopicPartition("orders", 0),
                        new PartitionReassignment(List.of(1, 2, 3), List.of(3), List.of(1))));
            }
            @Override public Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirectoryDescriptions(
                    Collection<Integer> brokerIds) {
                Map<String, LogDirDescription> directories = Map.of(
                        "/data/kafka", new LogDirDescription(null, Map.of(
                                new TopicPartition("orders", 0),
                                new ReplicaInfo(4096L, 12L, false))));
                return Map.of(1, KafkaFuture.completedFuture(directories));
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        assertNotNull(result.snapshot());
        ReassignmentEvidence reassignments = result.snapshot().reassignmentEvidence();
        assertEquals(ReassignmentEvidence.CollectionStatus.COLLECTED, reassignments.status());
        ReassignmentEvidence.ReplicaReassignment assignment =
                reassignments.reassignments().get(new PartitionRef("orders", 0));
        assertEquals(Set.of(1, 2, 3), assignment.replicas());
        assertEquals(Set.of(3), assignment.addingReplicas());
        assertEquals(Set.of(1), assignment.removingReplicas());

        ReplicaLogDirectoryEvidence logs = result.snapshot().logDirectoryEvidence();
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.COLLECTED, logs.status());
        ReplicaLogDirectoryEvidence.LogDirectory directory =
                logs.brokers().get(1).logDirectories().get("/data/kafka");
        assertFalse(directory.offline());
        assertEquals(4096L, directory.replicas().get(new PartitionRef("orders", 0)).sizeBytes());
        assertEquals(12L, directory.replicas().get(new PartitionRef("orders", 0)).offsetLag());

        assertSourceComplete(result, "reassignment-metadata");
        assertSourceComplete(result, "log-directory-metadata");
    }

    @Test
    void emptyCollectedReassignmentMapIsValidNotUnavailable() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public KafkaFuture<Map<TopicPartition, PartitionReassignment>> partitionReassignments() {
                return KafkaFuture.completedFuture(Map.of());
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        assertEquals(ReassignmentEvidence.CollectionStatus.COLLECTED,
                result.snapshot().reassignmentEvidence().status());
        assertTrue(result.snapshot().reassignmentEvidence().reassignments().isEmpty());
    }

    @Test
    void unsupportedReassignmentApiIsRecordedAsUnsupported() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public KafkaFuture<Map<TopicPartition, PartitionReassignment>> partitionReassignments() {
                throw new UnsupportedVersionException("ListPartitionReassignments is not supported");
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        assertEquals(ReassignmentEvidence.CollectionStatus.UNSUPPORTED,
                result.snapshot().reassignmentEvidence().status());
        assertNull(result.snapshot().reassignmentEvidence().reassignments());
        assertSourceStatus(result, "reassignment-metadata",
                ObservationSourceResult.Status.UNSUPPORTED);
    }

    @Test
    void reassignmentAuthorizationFailureIsErrorNotUnavailable() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public KafkaFuture<Map<TopicPartition, PartitionReassignment>> partitionReassignments() {
                throw new AuthorizationException("reassignment describe denied");
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        assertEquals(ReassignmentEvidence.CollectionStatus.ERROR,
                result.snapshot().reassignmentEvidence().status());
        assertSourceStatus(result, "reassignment-metadata", ObservationSourceResult.Status.FAILED);
    }

    @Test
    void offlineLogDirectoryProducesPartialEvidenceNotHealthy() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirectoryDescriptions(
                    Collection<Integer> brokerIds) {
                Map<String, LogDirDescription> directories = Map.of(
                        "/data/kafka", new LogDirDescription(
                                new org.apache.kafka.common.errors.KafkaStorageException("I/O error"),
                                Map.of(new TopicPartition("orders", 0), new ReplicaInfo(1024L, -1L, false))));
                return Map.of(1, KafkaFuture.completedFuture(directories));
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        ReplicaLogDirectoryEvidence logs = result.snapshot().logDirectoryEvidence();
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.PARTIAL, logs.status());
        ReplicaLogDirectoryEvidence.LogDirectory directory =
                logs.brokers().get(1).logDirectories().get("/data/kafka");
        assertTrue(directory.offline());
        assertNotNull(directory.error());
        assertNull(directory.replicas().get(new PartitionRef("orders", 0)).offsetLag(),
                "negative unknown offset lag must remain unknown, not zero");
        assertSourceStatus(result, "log-directory-metadata", ObservationSourceResult.Status.PARTIAL);
    }

    @Test
    void brokerLevelLogDirectoryFailureWithAnotherBrokerSuccessIsPartial() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public KafkaFuture<Collection<Node>> nodes() {
                return KafkaFuture.completedFuture(List.of(
                        new Node(1, "broker-1", 9092), new Node(2, "broker-2", 9092)));
            }
            @Override public Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirectoryDescriptions(
                    Collection<Integer> brokerIds) {
                Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> futures = new LinkedHashMap<>();
                futures.put(1, KafkaFuture.completedFuture(Map.of(
                        "/data", new LogDirDescription(null, Map.of()))));
                org.apache.kafka.common.internals.KafkaFutureImpl<Map<String, LogDirDescription>> failed =
                        new org.apache.kafka.common.internals.KafkaFutureImpl<>();
                failed.completeExceptionally(
                        new org.apache.kafka.common.errors.BrokerNotAvailableException("offline"));
                futures.put(2, failed);
                return futures;
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        ReplicaLogDirectoryEvidence logs = result.snapshot().logDirectoryEvidence();
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.PARTIAL, logs.status());
        assertEquals(ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED,
                logs.brokers().get(1).status());
        assertEquals(ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.UNAVAILABLE,
                logs.brokers().get(2).status());
        assertSourceStatus(result, "log-directory-metadata", ObservationSourceResult.Status.PARTIAL);
    }

    @Test
    void allLogDirectoryBrokersFailingUnsupportedIsUnsupported() throws Exception {
        FakeAdmin admin = new FakeAdmin();

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.UNSUPPORTED,
                result.snapshot().logDirectoryEvidence().status());
        assertNull(result.snapshot().logDirectoryEvidence().brokers());
        assertSourceStatus(result, "log-directory-metadata",
                ObservationSourceResult.Status.UNSUPPORTED);
    }

    @Test
    void timeoutIsUnavailableAndSingleBrokerTimeoutIsPartialWithBrokerScopePreserved() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public KafkaFuture<Collection<Node>> nodes() {
                return KafkaFuture.completedFuture(List.of(
                        new Node(1, "broker-1", 9092), new Node(2, "broker-2", 9092)));
            }
            @Override public KafkaFuture<Map<TopicPartition, PartitionReassignment>> partitionReassignments() {
                org.apache.kafka.common.internals.KafkaFutureImpl<Map<TopicPartition, PartitionReassignment>> failed =
                        new org.apache.kafka.common.internals.KafkaFutureImpl<>();
                failed.completeExceptionally(new java.util.concurrent.TimeoutException("timed out"));
                return failed;
            }
            @Override public Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirectoryDescriptions(
                    Collection<Integer> brokerIds) {
                Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> futures = new LinkedHashMap<>();
                futures.put(1, KafkaFuture.completedFuture(Map.of(
                        "/data", new LogDirDescription(null, Map.of()))));
                org.apache.kafka.common.internals.KafkaFutureImpl<Map<String, LogDirDescription>> timedOut =
                        new org.apache.kafka.common.internals.KafkaFutureImpl<>();
                timedOut.completeExceptionally(new java.util.concurrent.TimeoutException("broker timed out"));
                futures.put(2, timedOut);
                return futures;
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        assertEquals(ReassignmentEvidence.CollectionStatus.UNAVAILABLE,
                result.snapshot().reassignmentEvidence().status());
        assertNull(result.snapshot().reassignmentEvidence().reassignments());
        ReplicaLogDirectoryEvidence logs = result.snapshot().logDirectoryEvidence();
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.PARTIAL, logs.status());
        assertEquals(ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED,
                logs.brokers().get(1).status());
        assertEquals(ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.UNAVAILABLE,
                logs.brokers().get(2).status());
        assertNotNull(logs.detail());
    }

    @Test
    void deniedLogDirectoryAccessFailsWithoutRetryingAsPartial() throws Exception {
        FakeAdmin admin = new FakeAdmin() {
            @Override public Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirectoryDescriptions(
                    Collection<Integer> brokerIds) {
                org.apache.kafka.common.internals.KafkaFutureImpl<Map<String, LogDirDescription>> denied =
                        new org.apache.kafka.common.internals.KafkaFutureImpl<>();
                denied.completeExceptionally(new AuthorizationException("cluster action denied"));
                return Map.of(1, denied);
            }
        };

        var result = new KafkaMetadataSnapshotCollector(properties -> admin)
                .collectWithEvidence(properties(), 500, 0);

        ReplicaLogDirectoryEvidence logs = result.snapshot().logDirectoryEvidence();
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.ERROR, logs.status());
        assertNull(logs.brokers());
        assertTrue(logs.detail().contains("AuthorizationException"));
        assertSourceStatus(result, "log-directory-metadata", ObservationSourceResult.Status.FAILED);
    }

    @Test
    void rejectsMalformedReassignmentAndLogDirectoryResponses() {
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapReassignments(null, OBSERVED_AT));
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapLogDirectoryDescriptions(1, null));
        assertThrows(IllegalArgumentException.class,
                () -> KafkaMetadataSnapshotCollector.mapLogDirectoryDescriptions(1,
                        Map.of("", new LogDirDescription(null, Map.of()))));
        assertThrows(IllegalArgumentException.class,
                () -> new ReassignmentEvidence.ReplicaReassignment(Set.of(1), Set.of(2), Set.of()));
    }

    private static void assertSourceComplete(
            KafkaMetadataSnapshotCollector.PollCollectionResult result, String sourceName) {
        assertSourceStatus(result, sourceName, ObservationSourceResult.Status.COMPLETE);
    }

    private static void assertSourceStatus(
            KafkaMetadataSnapshotCollector.PollCollectionResult result,
            String sourceName, ObservationSourceResult.Status expected) {
        var source = result.attempt().sources().stream()
                .filter(item -> item.source().equals(sourceName))
                .findFirst().orElseThrow();
        assertEquals(expected, source.status());
    }

    private static Properties properties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "localhost:9092");
        return properties;
    }

    private static class FakeAdmin implements KafkaMetadataSnapshotCollector.AdminApi {
        @Override public KafkaFuture<String> clusterId() {
            return KafkaFuture.completedFuture("cluster-1");
        }
        @Override public KafkaFuture<Collection<Node>> nodes() {
            return KafkaFuture.completedFuture(List.of(new Node(1, "broker-1", 9092)));
        }
        @Override public KafkaFuture<Set<String>> topicNames() {
            return KafkaFuture.completedFuture(Set.of());
        }
        @Override public KafkaFuture<Map<String, TopicDescription>> topicDescriptions(
                Collection<String> names) {
            return KafkaFuture.completedFuture(Map.of());
        }
        @Override public KafkaFuture<FeatureMetadata> featureMetadata() {
            return KafkaFuture.completedFuture(null);
        }
        @Override public KafkaFuture<MetadataQuorumEvidence> metadataQuorum(Instant at) {
            return KafkaFuture.completedFuture(MetadataQuorumEvidence.unsupported(
                    at, "Mock Admin does not provide metadata quorum evidence"));
        }
        @Override public void close(java.time.Duration timeout) { }
    }
}
