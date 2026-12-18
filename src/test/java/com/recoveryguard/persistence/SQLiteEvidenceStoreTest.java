package com.recoveryguard.persistence;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.QuorumReplicaEvidence;
import com.recoveryguard.evidence.KafkaFeatureVersionSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationSourceResult;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineReconstructor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import static org.junit.jupiter.api.Assertions.*;

class SQLiteEvidenceStoreTest {
    @TempDir
    Path tempDir;

    private final Instant firstTime = Instant.parse("2026-11-27T00:00:00Z");
    private final Instant secondTime = Instant.parse("2026-11-27T00:00:10Z");

    @Test
    void storesSnapshotsAndTimelineAndCompletesInvestigation() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();

        PartitionRef partitionRef = new PartitionRef("orders", 0);
        ClusterMetadataSnapshot first = new ClusterMetadataSnapshot(
                "cluster-1", firstTime, Set.of(1, 2),
                Map.of(partitionRef, new PartitionMetadataSnapshot(
                        1, Set.of(1, 2), Set.of(1, 2), Set.of(2), Set.of(1))),
                Map.of(1, "rack-a", 2, "rack-b"),
                new FeatureMetadataEvidence(firstTime, 1,
                        FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                        Map.of(
                                FeatureMetadataEvidence.ELR_FEATURE_NAME,
                                new KafkaFeatureVersionSnapshot((short) 0, (short) 1,
                                        (short) 1, (short) 1),
                                "transaction.version",
                                new KafkaFeatureVersionSnapshot((short) 0, (short) 2,
                                        (short) 2, (short) 2)),
                        77L, null),
                new MetadataQuorumEvidence(firstTime,
                        MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                        1, 9L, 120L,
                        List.of(
                                new QuorumReplicaEvidence(2, "dir-2", 118L, 2L, 10L, 9L),
                                new QuorumReplicaEvidence(1, "dir-1", 120L, 0L, null, 10L)),
                        List.of(new QuorumReplicaEvidence(3, "dir-3", 110L, 10L, 10L, 8L)),
                        null));
        ClusterMetadataSnapshot second = snapshot(secondTime, Set.of(1, 2),
                new PartitionMetadataSnapshot(2, Set.of(1, 2), Set.of(1, 2)));

        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);

        RecoveryTimeline timeline = new RecoveryTimelineReconstructor()
                .reconstruct(List.of(first, second));
        store.persistTimeline(investigationId, timeline);
        store.verifyIntegrity(investigationId);
        store.completeInvestigation(investigationId, secondTime);

        InvestigationMetadata metadata = store.findInvestigation(investigationId);
        assertEquals(InvestigationStatus.COMPLETED, metadata.status());
        assertEquals("cluster-1", metadata.clusterId());
        assertEquals(secondTime, metadata.completedAt());
        assertEquals(SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION, metadata.schemaVersion());
        assertEquals(List.of(first, second), store.loadObservations(investigationId));
        ClusterMetadataSnapshot restored = store.loadObservations(investigationId).get(0);
        PartitionMetadataSnapshot restoredPartition = restored.partitions().get(partitionRef);
        assertEquals(Set.of(2), restoredPartition.eligibleLeaderReplicaIds());
        assertEquals(Set.of(1), restoredPartition.lastKnownEligibleLeaderReplicaIds());
        assertEquals(Map.of(1, "rack-a", 2, "rack-b"), restored.brokerRacks());
        assertEquals(FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                restored.featureMetadataEvidence().status());
        assertEquals(FeatureMetadataEvidence.ElrCapability.ENABLED,
                restored.featureMetadataEvidence().elrCapability());
        assertEquals((Long) 77L, restored.featureMetadataEvidence().finalizedFeaturesEpoch());
        assertEquals((short) 1, restored.featureMetadataEvidence().features()
                .get(FeatureMetadataEvidence.ELR_FEATURE_NAME).finalizedMaxVersionLevel());
        assertEquals(MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                restored.metadataQuorumEvidence().status());
        assertEquals(1, restored.metadataQuorumEvidence().leaderId());
        assertEquals(List.of(1, 2), restored.metadataQuorumEvidence().voters().stream()
                .map(QuorumReplicaEvidence::replicaId).toList());
        assertEquals(timeline, store.loadTimeline(investigationId));
    }

    @Test
    void persistsCaptureIdentityAndRequestedObservationScope() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID captureId = UUID.randomUUID();

        UUID investigationId = store.createInvestigation(captureId, 20,
                "cluster-bound", firstTime);

        InvestigationMetadata metadata = store.findInvestigation(investigationId);
        assertEquals(captureId, metadata.captureId());
        assertEquals(20, metadata.requestedObservationCount());
        assertEquals(SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION, metadata.schemaVersion());
    }

    @Test
    void marksUnfinishedInvestigationsInterruptedAfterRestart() {
        SQLiteEvidenceStore firstProcess = newStore();
        firstProcess.initialize();
        UUID investigationId = firstProcess.createInvestigation("cluster-1", firstTime);

        SQLiteEvidenceStore restartedProcess = newStore();
        restartedProcess.initialize();
        assertEquals(1, restartedProcess.recoverInterruptedInvestigations());

        assertEquals(InvestigationStatus.INTERRUPTED,
                restartedProcess.findInvestigation(investigationId).status());
        assertEquals(0, restartedProcess.recoverInterruptedInvestigations());
    }

    @Test
    void marksOnlyTheSelectedActiveInvestigationInterruptedOnShutdown() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID first = store.createInvestigation("cluster-1", firstTime);
        UUID second = store.createInvestigation("cluster-1", firstTime);

        assertTrue(store.interruptInvestigation(first));
        assertFalse(store.interruptInvestigation(first));
        assertEquals(InvestigationStatus.INTERRUPTED, store.findInvestigation(first).status());
        assertEquals(InvestigationStatus.IN_PROGRESS, store.findInvestigation(second).status());
    }

    @Test
    void rejectsNonContiguousObservationIndexes() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);

        assertThrows(PersistenceException.class,
                () -> store.appendObservation(investigationId, 1,
                        snapshot(firstTime, Set.of(1), null)));
    }

    @Test
    void rejectsTimelineThatDoesNotMatchStoredObservation() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        ClusterMetadataSnapshot first = snapshot(firstTime, Set.of(1, 2),
                new PartitionMetadataSnapshot(1, Set.of(1, 2), Set.of(1, 2)));
        ClusterMetadataSnapshot second = snapshot(secondTime, Set.of(1, 2),
                new PartitionMetadataSnapshot(2, Set.of(1, 2), Set.of(1, 2)));
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);

        RecoveryTimeline validTimeline = new RecoveryTimelineReconstructor()
                .reconstruct(List.of(first, second));
        RecoveryTimeline mismatched = new RecoveryTimeline("cluster-1",
                validTimeline.entries().stream().map(entry -> entry.observationIndex() == 1
                        ? new com.recoveryguard.evidence.RecoveryTimelineEntry(
                                entry.sequence(), 0, secondTime,
                                entry.occurredAt(), entry.type(), entry.orderingConfidence(),
                                entry.snapshot(), entry.event())
                        : entry).toList());

        assertThrows(PersistenceException.class,
                () -> store.persistTimeline(investigationId, mismatched));
    }

    @Test
    void detectsPayloadModification() throws Exception {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        store.appendObservation(investigationId, 0, snapshot(firstTime, Set.of(1), null));

        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER observations_no_update");
            statement.execute("UPDATE observations SET payload_json = '{}' "
                    + "WHERE investigation_id = '" + investigationId + "'");
        }

        assertThrows(PersistenceException.class, () -> store.verifyIntegrity(investigationId));
    }

    @Test
    void preventsUpdatesToCommittedObservationRows() throws Exception {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        store.appendObservation(investigationId, 0, snapshot(firstTime, Set.of(1), null));

        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            assertThrows(java.sql.SQLException.class, () -> statement.execute(
                    "UPDATE observations SET payload_json = '{}' "
                            + "WHERE investigation_id = '" + investigationId + "'"));
        }
    }

    @Test
    void persistsAndVerifiesPollAttemptsBeforeClusterIdentityExists() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID captureId = UUID.randomUUID();
        ObservationPollAttempt failed = new ObservationPollAttempt(
                0, firstTime, firstTime.plusSeconds(1), ObservationPollAttempt.Status.FAILED,
                null, List.of(new ObservationSourceResult("metadata-collection",
                ObservationSourceResult.Status.FAILED, null, "connection timeout",
                firstTime, firstTime.plusMillis(1))),
                null, "connection timeout");
        ObservationPollAttempt complete = new ObservationPollAttempt(
                1, secondTime, secondTime.plusSeconds(1), ObservationPollAttempt.Status.COMPLETE,
                secondTime, List.of(new ObservationSourceResult("cluster",
                ObservationSourceResult.Status.COMPLETE, "cluster-ref", null,
                secondTime, secondTime.plusMillis(1))),
                "observation:1", null);

        store.appendPollAttempt(captureId, failed);
        store.appendPollAttempt(captureId, complete);

        assertEquals(List.of(failed, complete), store.loadPollAttempts(captureId));
    }

    @Test
    void migratesLegacyTimelineConstraintWithoutDroppingExistingRows() throws Exception {
        SQLiteEvidenceStore store = newStore();
        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE timeline_entries (
                        investigation_id TEXT NOT NULL,
                        sequence INTEGER NOT NULL,
                        observation_index INTEGER NOT NULL,
                        entry_type TEXT NOT NULL CHECK (
                            entry_type IN ('SNAPSHOT', 'BROKER_EVENT', 'PARTITION_EVENT')
                        ),
                        observed_at TEXT NOT NULL,
                        occurred_at TEXT,
                        ordering_confidence TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        payload_sha256 TEXT NOT NULL,
                        PRIMARY KEY (investigation_id, sequence)
                    )
                    """);
        }

        store.initialize();

        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement();
             var result = statement.executeQuery(
                     "SELECT sql FROM sqlite_master WHERE type='table' AND name='timeline_entries'")) {
            assertTrue(result.next());
            assertTrue(result.getString(1).contains("UNCLASSIFIED_CHANGE"));
            assertTrue(result.getString(1).contains("QUORUM_EVENT"));
        }
    }

    @Test
    void persistsAndReloadsQuorumTimelineEvents() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        ClusterMetadataSnapshot first = quorumSnapshot(firstTime, 1, List.of(1, 2));
        ClusterMetadataSnapshot second = quorumSnapshot(secondTime, 2, List.of(2, 3));
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);

        RecoveryTimeline timeline = new RecoveryTimelineReconstructor()
                .reconstruct(List.of(first, second));
        store.persistTimeline(investigationId, timeline);

        RecoveryTimeline restored = store.loadTimeline(investigationId);
        assertEquals(timeline, restored);
        assertTrue(restored.entries().stream().anyMatch(entry ->
                entry.type() == com.recoveryguard.evidence.TimelineEntryType.QUORUM_EVENT
                        && entry.event().signal()
                                == com.recoveryguard.evidence.RecoverySignal.QUORUM_LEADER_CHANGED));
        assertTrue(restored.entries().stream().anyMatch(entry ->
                entry.type() == com.recoveryguard.evidence.TimelineEntryType.QUORUM_EVENT
                        && entry.event().signal()
                                == com.recoveryguard.evidence.RecoverySignal.QUORUM_VOTERS_CHANGED));
    }

    private ClusterMetadataSnapshot quorumSnapshot(Instant observedAt, int leaderId, List<Integer> voterIds) {
        List<QuorumReplicaEvidence> voters = voterIds.stream()
                .map(id -> new QuorumReplicaEvidence(id, "dir-" + id, 100L, 0L, null, null))
                .toList();
        MetadataQuorumEvidence quorum = new MetadataQuorumEvidence(observedAt,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                leaderId, 5L, 100L, voters, List.of(), null);
        return new ClusterMetadataSnapshot("cluster-1", observedAt, Set.of(1, 2, 3), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(observedAt, "feature metadata not requested"),
                quorum);
    }

    @Test
    void persistsUnsupportedQuorumStateWithoutEmptyReplicaLists() {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        MetadataQuorumEvidence unsupported = MetadataQuorumEvidence.unsupported(
                firstTime, "DescribeMetadataQuorum is not supported");
        ClusterMetadataSnapshot snapshot = new ClusterMetadataSnapshot(
                "cluster-1", firstTime, Set.of(1), Map.of(), Map.of(),
                FeatureMetadataEvidence.unavailable(firstTime, "not requested"), unsupported);
        store.appendObservation(investigationId, 0, snapshot);

        MetadataQuorumEvidence restored = store.loadObservations(investigationId).get(0)
                .metadataQuorumEvidence();
        assertEquals(MetadataQuorumEvidence.CollectionStatus.UNSUPPORTED, restored.status());
        assertNull(restored.voters());
        assertNull(restored.observers());
        assertEquals("DescribeMetadataQuorum is not supported", restored.detail());
    }

    @Test
    void readsLegacySchemaV3SnapshotWithoutQuorumFieldsAsUnavailable() throws Exception {
        SQLiteEvidenceStore store = newStore();
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", firstTime);
        ClusterMetadataSnapshot snapshot = snapshot(firstTime, Set.of(1), null);
        store.appendObservation(investigationId, 0, snapshot);

        ObjectMapper mapper = new ObjectMapper();
        String currentPayload;
        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             var query = connection.prepareStatement(
                     "SELECT payload_json FROM observations WHERE investigation_id = ?")) {
            query.setString(1, investigationId.toString());
            try (var result = query.executeQuery()) {
                assertTrue(result.next());
                currentPayload = result.getString(1);
            }
        }
        ObjectNode legacyPayload = (ObjectNode) mapper.readTree(currentPayload);
        legacyPayload.remove("quorumMetadata");
        String legacyJson = mapper.writeValueAsString(legacyPayload);
        String legacyHash = observationHash(investigationId, 0, firstTime, legacyJson);

        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement trigger = connection.createStatement();
             var update = connection.prepareStatement("""
                     UPDATE observations SET payload_json = ?, payload_sha256 = ?
                     WHERE investigation_id = ? AND observation_index = 0
                     """);
             var version = connection.prepareStatement(
                     "UPDATE investigations SET schema_version = 3 WHERE investigation_id = ?")) {
            // Build a legacy database fixture. Restore the append-only trigger
            // before the store reads the simulated v3 payload.
            trigger.execute("DROP TRIGGER observations_no_update");
            update.setString(1, legacyJson);
            update.setString(2, legacyHash);
            update.setString(3, investigationId.toString());
            assertEquals(1, update.executeUpdate());
            version.setString(1, investigationId.toString());
            assertEquals(1, version.executeUpdate());
            trigger.execute("""
                    CREATE TRIGGER observations_no_update
                    BEFORE UPDATE ON observations BEGIN
                        SELECT RAISE(ABORT, 'evidence observations are append-only');
                    END
                    """);
        }

        store.initialize();
        assertEquals(SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION,
                store.findInvestigation(investigationId).schemaVersion());
        ClusterMetadataSnapshot restored = store.loadObservations(investigationId).get(0);
        assertEquals(MetadataQuorumEvidence.CollectionStatus.UNAVAILABLE,
                restored.metadataQuorumEvidence().status());
        assertNull(restored.metadataQuorumEvidence().voters());
        assertNull(restored.metadataQuorumEvidence().observers());
        assertTrue(restored.metadataQuorumEvidence().detail().contains("not recorded"));
    }

    @Test
    void serializesQuorumEvidenceInDeterministicOrder() {
        MetadataQuorumEvidence quorum = new MetadataQuorumEvidence(firstTime,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                1, 3L, 50L,
                List.of(
                        new QuorumReplicaEvidence(3, "dir-3", 45L, 5L, null, null),
                        new QuorumReplicaEvidence(1, "dir-1", 50L, 0L, null, null),
                        new QuorumReplicaEvidence(2, "dir-2", 48L, 2L, null, null)),
                List.of(
                        new QuorumReplicaEvidence(5, "dir-5", 40L, 10L, null, null),
                        new QuorumReplicaEvidence(4, "dir-4", 42L, 8L, null, null)),
                null);
        MetadataQuorumEvidence reordered = new MetadataQuorumEvidence(firstTime,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                1, 3L, 50L,
                List.of(
                        new QuorumReplicaEvidence(1, "dir-1", 50L, 0L, null, null),
                        new QuorumReplicaEvidence(2, "dir-2", 48L, 2L, null, null),
                        new QuorumReplicaEvidence(3, "dir-3", 45L, 5L, null, null)),
                List.of(
                        new QuorumReplicaEvidence(4, "dir-4", 42L, 8L, null, null),
                        new QuorumReplicaEvidence(5, "dir-5", 40L, 10L, null, null)),
                null);
        ClusterMetadataSnapshot snapshot = new ClusterMetadataSnapshot(
                "cluster-1", firstTime, Set.of(1, 2, 3), Map.of(), Map.of(),
                FeatureMetadataEvidence.unavailable(firstTime, "not requested"), quorum);
        ClusterMetadataSnapshot reorderedSnapshot = new ClusterMetadataSnapshot(
                "cluster-1", firstTime, Set.of(1, 2, 3), Map.of(), Map.of(),
                FeatureMetadataEvidence.unavailable(firstTime, "not requested"), reordered);
        EvidenceJsonCodec codec = new EvidenceJsonCodec();

        assertEquals(codec.encodeSnapshot(snapshot), codec.encodeSnapshot(reorderedSnapshot));
        assertTrue(codec.encodeSnapshot(snapshot).indexOf("\"replicaId\":1")
                < codec.encodeSnapshot(snapshot).indexOf("\"replicaId\":2"));
        assertTrue(codec.encodeSnapshot(snapshot).indexOf("\"replicaId\":4")
                < codec.encodeSnapshot(snapshot).indexOf("\"replicaId\":5"));
    }

    private static String observationHash(UUID investigationId, int index,
                                           Instant observedAt, String payload) throws NoSuchAlgorithmException {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(
                (investigationId + "|" + index + "|" + observedAt + "|" + payload)
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest);
    }

    private SQLiteEvidenceStore newStore() {
        return new SQLiteEvidenceStore(tempDir.resolve("recoveryguard.db"), "test-version");
    }

    private static ClusterMetadataSnapshot snapshot(
            Instant observedAt, Set<Integer> brokers, PartitionMetadataSnapshot partition) {
        Map<PartitionRef, PartitionMetadataSnapshot> partitions = partition == null
                ? Map.of()
                : Map.of(new PartitionRef("orders", 0), partition);
        return new ClusterMetadataSnapshot("cluster-1", observedAt, brokers, partitions);
    }
}
