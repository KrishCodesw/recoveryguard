package com.recoveryguard.persistence;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PersistenceLifecycleTest {
    @TempDir
    Path tempDir;

    private static final Instant AT = Instant.parse("2027-01-01T10:00:00Z");

    @Test
    void migratesLegacyV3SchemaAddingColumnsAndAdvancingVersion() throws Exception {
        Path database = tempDir.resolve("legacy-v3.db");
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database);
             Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE investigations (
                        investigation_id TEXT PRIMARY KEY NOT NULL,
                        cluster_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        started_at TEXT NOT NULL,
                        completed_at TEXT,
                        schema_version INTEGER NOT NULL,
                        product_version TEXT NOT NULL
                    )
                    """);
            statement.execute("""
                    INSERT INTO investigations
                    (investigation_id, cluster_id, status, created_at, started_at,
                     completed_at, schema_version, product_version)
                    VALUES ('11111111-1111-1111-1111-111111111111', 'cluster-legacy',
                            'COMPLETED', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z',
                            '2026-01-01T00:00:05Z', 3, '0.1.0')
                    """);
        }

        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test");
        store.initialize();

        InvestigationMetadata metadata = store.findInvestigation(
                UUID.fromString("11111111-1111-1111-1111-111111111111"));
        assertEquals(SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION, metadata.schemaVersion());
        assertNull(metadata.captureId());
        assertNull(metadata.requestedObservationCount());
        assertEquals("cluster-legacy", metadata.clusterId());
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database);
             Statement query = connection.createStatement();
             ResultSet result = query.executeQuery("PRAGMA table_info(investigations)")) {
            boolean captureColumn = false;
            boolean requestedColumn = false;
            while (result.next()) {
                String name = result.getString("name");
                captureColumn |= "capture_id".equals(name);
                requestedColumn |= "requested_observation_count".equals(name);
            }
            assertTrue(captureColumn);
            assertTrue(requestedColumn);
        }
    }

    @Test
    void rejectsNewerAndOlderUnsupportedSchemaVersionsWithoutLosingRows() throws Exception {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("versions.db"), "test");
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", AT);

        setSchemaVersion(store.databasePath(), investigationId, 7);
        assertThrows(PersistenceException.class, () -> {
            SQLiteEvidenceStore newer = new SQLiteEvidenceStore(
                    tempDir.resolve("versions.db"), "test");
            newer.initialize();
        });
        assertEquals(7, readSchemaVersion(store.databasePath(), investigationId));

        setSchemaVersion(store.databasePath(), investigationId, 2);
        assertThrows(PersistenceException.class, () -> {
            SQLiteEvidenceStore older = new SQLiteEvidenceStore(
                    tempDir.resolve("versions.db"), "test");
            older.initialize();
        });
        assertEquals(2, readSchemaVersion(store.databasePath(), investigationId));
    }

    @Test
    void rollsBackFailedTimelineMigrationAndPreservesPriorSchema() throws Exception {
        Path database = tempDir.resolve("failed-migration.db");
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database);
             Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE investigations (
                        investigation_id TEXT PRIMARY KEY NOT NULL,
                        capture_id TEXT,
                        requested_observation_count INTEGER,
                        cluster_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        started_at TEXT NOT NULL,
                        completed_at TEXT,
                        schema_version INTEGER NOT NULL,
                        product_version TEXT NOT NULL
                    )
                    """);
            statement.execute("""
                    INSERT INTO investigations
                    (investigation_id, cluster_id, status, created_at, started_at,
                     completed_at, schema_version, product_version)
                    VALUES ('22222222-2222-2222-2222-222222222222', 'cluster-old',
                            'COMPLETED', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z',
                            '2026-01-01T00:00:05Z', 3, '0.1.0')
                    """);
            statement.execute("""
                    CREATE TABLE observations (
                        investigation_id TEXT NOT NULL,
                        observation_index INTEGER NOT NULL,
                        observed_at TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        payload_sha256 TEXT NOT NULL,
                        PRIMARY KEY (investigation_id, observation_index)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE timeline_entries (
                        investigation_id TEXT NOT NULL,
                        sequence INTEGER NOT NULL,
                        observation_index INTEGER NOT NULL,
                        entry_type TEXT NOT NULL,
                        observed_at TEXT NOT NULL,
                        occurred_at TEXT,
                        ordering_confidence TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        payload_sha256 TEXT NOT NULL,
                        PRIMARY KEY (investigation_id, sequence)
                    )
                    """);
            statement.execute("""
                    INSERT INTO timeline_entries
                    (investigation_id, sequence, observation_index, entry_type, observed_at,
                     ordering_confidence, payload_json, payload_sha256)
                    VALUES ('22222222-2222-2222-2222-222222222222', 1, 0, 'BOGUS',
                            '2026-01-01T00:00:00Z', 'OBSERVED_ORDER', '{}',
                            '0000000000000000000000000000000000000000000000000000000000000000')
                    """);
        }

        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test");
        assertThrows(PersistenceException.class, store::initialize);

        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database);
             Statement query = connection.createStatement()) {
            try (ResultSet tables = query.executeQuery(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'timeline_entries%'")) {
                assertTrue(tables.next());
                assertEquals("timeline_entries", tables.getString(1));
                assertFalse(tables.next());
            }
            try (ResultSet rows = query.executeQuery("SELECT COUNT(*) FROM timeline_entries")) {
                assertTrue(rows.next());
                assertEquals(1, rows.getInt(1));
            }
            try (ResultSet versions = query.executeQuery(
                    "SELECT schema_version FROM investigations")) {
                assertTrue(versions.next());
                assertEquals(3, versions.getInt(1));
            }
        }
    }

    @Test
    void concurrentWritersAppendExactlyOneObservationPerIndex() throws Exception {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("concurrent.db"), "test");
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", AT);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> first = executor.submit(() -> attemptAppend(
                    store, investigationId, start, Instant.parse("2027-01-01T10:00:00Z")));
            Future<Boolean> second = executor.submit(() -> attemptAppend(
                    store, investigationId, start, Instant.parse("2027-01-01T10:00:00Z")));
            start.countDown();
            int successes = (first.get(20, TimeUnit.SECONDS) ? 1 : 0)
                    + (second.get(20, TimeUnit.SECONDS) ? 1 : 0);
            assertEquals(1, successes);
        } finally {
            executor.shutdownNow();
        }
        assertEquals(1, store.loadObservations(investigationId).size());
        store.verifyIntegrity(investigationId);
    }

    private static boolean attemptAppend(SQLiteEvidenceStore store, UUID investigationId,
                                         CountDownLatch start, Instant at) throws Exception {
        start.await(5, TimeUnit.SECONDS);
        try {
            store.appendObservation(investigationId, 0, snapshot(at));
            return true;
        } catch (PersistenceException exception) {
            return false;
        }
    }

    @Test
    void failedWriteRollsBackAndPreservesLastValidEvidenceState() throws Exception {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("failure.db"), "test");
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", AT);
        store.appendObservation(investigationId, 0, snapshot(AT));

        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TRIGGER simulate_storage_failure
                    BEFORE INSERT ON observations
                    BEGIN
                        SELECT RAISE(ABORT, 'simulated disk full');
                    END
                    """);
        }
        assertThrows(PersistenceException.class,
                () -> store.appendObservation(investigationId, 1,
                        snapshot(AT.plusSeconds(10))));
        assertEquals(1, store.loadObservations(investigationId).size());
        store.verifyIntegrity(investigationId);

        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER simulate_storage_failure");
        }
        store.appendObservation(investigationId, 1, snapshot(AT.plusSeconds(10)));
        assertEquals(2, store.loadObservations(investigationId).size());
        store.verifyIntegrity(investigationId);
    }

    @Test
    void rejectsCorruptedDatabaseFileInsteadOfTreatingItAsEmpty() throws Exception {
        Path database = tempDir.resolve("corrupt.db");
        Files.writeString(database, "this is not a sqlite database");
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test");
        assertThrows(PersistenceException.class, store::initialize);
    }

    private static ClusterMetadataSnapshot snapshot(Instant at) {
        PartitionMetadataSnapshot partition = new PartitionMetadataSnapshot(
                1, Set.of(1, 2), Set.of(1, 2));
        return new ClusterMetadataSnapshot("cluster-1", at, Set.of(1, 2),
                Map.of(new PartitionRef("orders", 0), partition),
                Map.of(1, "rack-a", 2, "rack-b"),
                FeatureMetadataEvidence.unavailable(at, "not requested"),
                MetadataQuorumEvidence.unavailable(at, "not requested"));
    }

    private static void setSchemaVersion(Path database, UUID investigationId, int version)
            throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database);
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE investigations SET schema_version = ? WHERE investigation_id = ?")) {
            update.setInt(1, version);
            update.setString(2, investigationId.toString());
            assertEquals(1, update.executeUpdate());
        }
    }

    private static int readSchemaVersion(Path database, UUID investigationId) throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database);
             PreparedStatement query = connection.prepareStatement(
                     "SELECT schema_version FROM investigations WHERE investigation_id = ?")) {
            query.setString(1, investigationId.toString());
            try (ResultSet result = query.executeQuery()) {
                assertTrue(result.next());
                return result.getInt(1);
            }
        }
    }

    @Test
    void migrationCoversEveryReleasedSchemaVersion() throws Exception {
        for (int version : List.of(3, 4, 5, 6)) {
            Path database = tempDir.resolve("release-v" + version + ".db");
            SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test");
            store.initialize();
            UUID investigationId = store.createInvestigation("cluster-1", AT);
            setSchemaVersion(database, investigationId, version);
            SQLiteEvidenceStore reopened = new SQLiteEvidenceStore(database, "test");
            reopened.initialize();
            assertEquals(SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION,
                    reopened.findInvestigation(investigationId).schemaVersion());
        }
    }
}
