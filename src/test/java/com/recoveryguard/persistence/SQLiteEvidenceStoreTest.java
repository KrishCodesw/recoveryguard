package com.recoveryguard.persistence;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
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
                        77L, null));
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
        assertEquals(timeline, store.loadTimeline(investigationId));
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
        }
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
