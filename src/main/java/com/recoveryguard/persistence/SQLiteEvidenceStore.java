package com.recoveryguard.persistence;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineEntry;
import com.recoveryguard.security.SensitiveValueRedactor;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * SQLite-backed, append-only storage for RecoveryGuard evidence.
 *
 * <p>One instance uses one database file. Each operation opens its own JDBC
 * connection. Call recoverInterruptedInvestigations once when the application
 * starts, before accepting new work.</p>
 */
public final class SQLiteEvidenceStore {
    /** Oldest released schema this build can migrate in place. Newer schemas are rejected. */
    public static final int MIN_SUPPORTED_SCHEMA_VERSION = 3;
    public static final int CURRENT_SCHEMA_VERSION = 6;

    private final Path databasePath;
    private final String jdbcUrl;
    private final String productVersion;
    private final EvidenceJsonCodec codec = new EvidenceJsonCodec();

    public SQLiteEvidenceStore(Path databasePath, String productVersion) {
        this.databasePath = Objects.requireNonNull(databasePath, "databasePath is required")
                .toAbsolutePath().normalize();
        if (productVersion == null || productVersion.isBlank()) {
            throw new IllegalArgumentException("productVersion cannot be blank");
        }
        this.productVersion = productVersion;
        this.jdbcUrl = "jdbc:sqlite:" + this.databasePath;
    }

    /** Creates the database schema. Safe to call more than once. */
    public void initialize() {
        try {
            Path parent = databasePath.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (Connection connection = openConnection()) {
                try (Statement pragma = connection.createStatement()) {
                    pragma.execute("PRAGMA journal_mode = WAL");
                    pragma.execute("PRAGMA synchronous = FULL");
                }
                // Schema creation and every migration run in one transaction so a
                // failed migration leaves the prior schema and rows intact.
                connection.setAutoCommit(false);
                try {
                    try (Statement statement = connection.createStatement()) {
                        statement.execute("""
                                CREATE TABLE IF NOT EXISTS investigations (
                                    investigation_id TEXT PRIMARY KEY NOT NULL,
                                    capture_id TEXT,
                                    requested_observation_count INTEGER CHECK (requested_observation_count IS NULL OR requested_observation_count > 0),
                                    cluster_id TEXT NOT NULL CHECK (length(trim(cluster_id)) > 0),
                                    status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'INTERRUPTED')),
                                    created_at TEXT NOT NULL,
                                    started_at TEXT NOT NULL,
                                    completed_at TEXT,
                                    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
                                    product_version TEXT NOT NULL CHECK (length(trim(product_version)) > 0),
                                    CHECK (
                                        (status = 'COMPLETED' AND completed_at IS NOT NULL)
                                        OR (status IN ('IN_PROGRESS', 'INTERRUPTED') AND completed_at IS NULL)
                                    )
                                )
                                """);
                        statement.execute("""
                                CREATE TABLE IF NOT EXISTS poll_attempts (
                                    capture_id TEXT NOT NULL,
                                    attempt_index INTEGER NOT NULL CHECK (attempt_index >= 0),
                                    started_at TEXT NOT NULL,
                                    completed_at TEXT NOT NULL,
                                    payload_json TEXT NOT NULL,
                                    payload_sha256 TEXT NOT NULL CHECK (length(payload_sha256) = 64),
                                    PRIMARY KEY (capture_id, attempt_index)
                                )
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS poll_attempts_no_update
                                BEFORE UPDATE ON poll_attempts BEGIN
                                    SELECT RAISE(ABORT, 'poll attempt evidence is append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS poll_attempts_no_delete
                                BEFORE DELETE ON poll_attempts BEGIN
                                    SELECT RAISE(ABORT, 'poll attempt evidence is append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE INDEX IF NOT EXISTS idx_investigations_cluster_created
                                ON investigations(cluster_id, created_at)
                                """);
                        statement.execute("""
                                CREATE TABLE IF NOT EXISTS observations (
                                    investigation_id TEXT NOT NULL,
                                    observation_index INTEGER NOT NULL CHECK (observation_index >= 0),
                                    observed_at TEXT NOT NULL,
                                    payload_json TEXT NOT NULL,
                                    payload_sha256 TEXT NOT NULL CHECK (length(payload_sha256) = 64),
                                    PRIMARY KEY (investigation_id, observation_index),
                                    FOREIGN KEY (investigation_id)
                                        REFERENCES investigations(investigation_id) ON DELETE RESTRICT
                                )
                                """);
                        statement.execute("""
                                CREATE TABLE IF NOT EXISTS timeline_entries (
                                    investigation_id TEXT NOT NULL,
                                    sequence INTEGER NOT NULL CHECK (sequence > 0),
                                    observation_index INTEGER NOT NULL CHECK (observation_index >= 0),
                                    entry_type TEXT NOT NULL CHECK (
                                        entry_type IN ('SNAPSHOT', 'BROKER_EVENT', 'PARTITION_EVENT', 'QUORUM_EVENT', 'UNCLASSIFIED_CHANGE')
                                    ),
                                    observed_at TEXT NOT NULL,
                                    occurred_at TEXT,
                                    ordering_confidence TEXT NOT NULL CHECK (
                                        ordering_confidence IN ('OBSERVED_ORDER', 'SAME_OBSERVATION', 'UNKNOWN_ORDER')
                                    ),
                                    payload_json TEXT NOT NULL,
                                    payload_sha256 TEXT NOT NULL CHECK (length(payload_sha256) = 64),
                                    PRIMARY KEY (investigation_id, sequence),
                                    FOREIGN KEY (investigation_id, observation_index)
                                        REFERENCES observations(investigation_id, observation_index)
                                        ON DELETE RESTRICT
                                )
                                """);
                        migrateTimelineEntryTypes(connection);
                        migrateInvestigationCaptureColumns(connection);
                        migrateInvestigationSchemaVersions(connection);
                        statement.execute("""
                                CREATE INDEX IF NOT EXISTS idx_timeline_entries_observation
                                ON timeline_entries(investigation_id, observation_index, sequence)
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS observations_no_update
                                BEFORE UPDATE ON observations BEGIN
                                    SELECT RAISE(ABORT, 'evidence observations are append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS observations_no_delete
                                BEFORE DELETE ON observations BEGIN
                                    SELECT RAISE(ABORT, 'evidence observations are append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS timeline_entries_no_update
                                BEFORE UPDATE ON timeline_entries BEGIN
                                    SELECT RAISE(ABORT, 'timeline evidence is append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS timeline_entries_no_delete
                                BEFORE DELETE ON timeline_entries BEGIN
                                    SELECT RAISE(ABORT, 'timeline evidence is append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS investigation_status_transition
                                BEFORE UPDATE OF status ON investigations
                                WHEN NOT (OLD.status = 'IN_PROGRESS'
                                          AND NEW.status IN ('COMPLETED', 'INTERRUPTED'))
                                BEGIN
                                    SELECT RAISE(ABORT, 'invalid investigation status transition');
                                END
                                """);
                        statement.execute("""
                                CREATE TABLE IF NOT EXISTS audit_events (
                                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                    occurred_at TEXT NOT NULL,
                                    actor TEXT NOT NULL CHECK (length(trim(actor)) > 0),
                                    action TEXT NOT NULL,
                                    resource_type TEXT NOT NULL CHECK (length(trim(resource_type)) > 0),
                                    resource_id TEXT,
                                    outcome TEXT NOT NULL CHECK (outcome IN ('SUCCESS', 'DENIED', 'FAILURE')),
                                    detail TEXT
                                )
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS audit_events_no_update
                                BEFORE UPDATE ON audit_events BEGIN
                                    SELECT RAISE(ABORT, 'audit events are append-only');
                                END
                                """);
                        statement.execute("""
                                CREATE TRIGGER IF NOT EXISTS audit_events_no_delete
                                BEFORE DELETE ON audit_events BEGIN
                                    SELECT RAISE(ABORT, 'audit events are append-only');
                                END
                                """);
                    }
                    connection.commit();
                } catch (SQLException | RuntimeException exception) {
                    connection.rollback();
                    throw exception;
                }
            }
        } catch (IOException | SQLException exception) {
            throw new PersistenceException("Could not initialize SQLite evidence database", exception);
        }
    }

    /**
     * Rebuilds the timeline table when an older schema does not accept the
     * additive timeline entry types. Existing rows and hashes are copied unchanged.
     */
    private static void migrateTimelineEntryTypes(Connection connection) throws SQLException {
        String definition;
        try (PreparedStatement query = connection.prepareStatement(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'timeline_entries'");
             ResultSet result = query.executeQuery()) {
            if (!result.next()) return;
            definition = result.getString(1);
        }
        if (definition != null && definition.contains("UNCLASSIFIED_CHANGE")
                && definition.contains("QUORUM_EVENT")) return;
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER IF EXISTS timeline_entries_no_update");
            statement.execute("DROP TRIGGER IF EXISTS timeline_entries_no_delete");
            statement.execute("DROP INDEX IF EXISTS idx_timeline_entries_observation");
            statement.execute("ALTER TABLE timeline_entries RENAME TO timeline_entries_legacy");
            statement.execute("""
                    CREATE TABLE timeline_entries (
                        investigation_id TEXT NOT NULL,
                        sequence INTEGER NOT NULL CHECK (sequence > 0),
                        observation_index INTEGER NOT NULL CHECK (observation_index >= 0),
                        entry_type TEXT NOT NULL CHECK (
                            entry_type IN ('SNAPSHOT', 'BROKER_EVENT', 'PARTITION_EVENT', 'QUORUM_EVENT', 'UNCLASSIFIED_CHANGE')
                        ),
                        observed_at TEXT NOT NULL,
                        occurred_at TEXT,
                        ordering_confidence TEXT NOT NULL CHECK (
                            ordering_confidence IN ('OBSERVED_ORDER', 'SAME_OBSERVATION', 'UNKNOWN_ORDER')
                        ),
                        payload_json TEXT NOT NULL,
                        payload_sha256 TEXT NOT NULL CHECK (length(payload_sha256) = 64),
                        PRIMARY KEY (investigation_id, sequence),
                        FOREIGN KEY (investigation_id, observation_index)
                            REFERENCES observations(investigation_id, observation_index)
                            ON DELETE RESTRICT
                    )
                    """);
            statement.execute("""
                    INSERT INTO timeline_entries
                    (investigation_id, sequence, observation_index, entry_type, observed_at,
                     occurred_at, ordering_confidence, payload_json, payload_sha256)
                    SELECT investigation_id, sequence, observation_index, entry_type, observed_at,
                           occurred_at, ordering_confidence, payload_json, payload_sha256
                    FROM timeline_entries_legacy
                    """);
            statement.execute("DROP TABLE timeline_entries_legacy");
        }
    }

    /**
     * Advances supported older investigation records after the additive reader and
     * timeline migrations are in place. Older snapshot payloads remain unchanged;
     * the codec reads missing fields as UNAVAILABLE. Newer schemas are rejected
     * instead of being downgraded.
     */
    private static void migrateInvestigationSchemaVersions(Connection connection) throws SQLException {
        int minimum = 0;
        int maximum = 0;
        try (Statement query = connection.createStatement();
             ResultSet result = query.executeQuery(
                     "SELECT MIN(schema_version), MAX(schema_version) FROM investigations")) {
            if (result.next()) {
                minimum = result.getInt(1);
                boolean noRows = result.wasNull();
                maximum = result.getInt(2);
                if (!noRows && (minimum < MIN_SUPPORTED_SCHEMA_VERSION
                        || maximum > CURRENT_SCHEMA_VERSION)) {
                    throw new PersistenceException(
                            "Unsupported evidence schema version range: " + minimum + ".." + maximum
                                    + " (supported " + MIN_SUPPORTED_SCHEMA_VERSION
                                    + ".." + CURRENT_SCHEMA_VERSION + ")");
                }
            }
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE investigations SET schema_version = ? WHERE schema_version < ?")) {
            statement.setInt(1, CURRENT_SCHEMA_VERSION);
            statement.setInt(2, CURRENT_SCHEMA_VERSION);
            statement.executeUpdate();
        }
    }

    private static void migrateInvestigationCaptureColumns(Connection connection) throws SQLException {
        addColumnIfMissing(connection, "investigations", "capture_id", "TEXT");
        addColumnIfMissing(connection, "investigations", "requested_observation_count", "INTEGER");
    }

    private static void addColumnIfMissing(Connection connection, String table,
                                           String column, String definition) throws SQLException {
        try {
            try (PreparedStatement statement = connection.prepareStatement(
                    "ALTER TABLE " + table + " ADD COLUMN " + column + " " + definition)) {
                statement.executeUpdate();
            }
        } catch (SQLException exception) {
            String message = exception.getMessage();
            if (message == null
                    || !message.toLowerCase(java.util.Locale.ROOT).contains("duplicate column")) {
                throw exception;
            }
        }
    }

    /** Creates a new investigation and returns its unique ID. */
    public UUID createInvestigation(String clusterId, Instant startedAt) {
        if (clusterId == null || clusterId.isBlank() || startedAt == null) {
            throw new IllegalArgumentException("clusterId and startedAt are required");
        }
        UUID id = UUID.randomUUID();
        Instant createdAt = Instant.now();
        String sql = """
                INSERT INTO investigations
                (investigation_id, cluster_id, status, created_at, started_at,
                 completed_at, schema_version, product_version)
                VALUES (?, ?, 'IN_PROGRESS', ?, ?, NULL, ?, ?)
                """;
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, id.toString());
            statement.setString(2, clusterId);
            statement.setString(3, createdAt.toString());
            statement.setString(4, startedAt.toString());
            statement.setInt(5, CURRENT_SCHEMA_VERSION);
            statement.setString(6, productVersion);
            statement.executeUpdate();
            return id;
        } catch (SQLException exception) {
            throw new PersistenceException("Could not create investigation", exception);
        }
    }

    /** Creates an investigation bound to the capture and requested poll scope. */
    public UUID createInvestigation(UUID captureId, int requestedObservationCount,
                                    String clusterId, Instant startedAt) {
        Objects.requireNonNull(captureId, "captureId is required");
        if (requestedObservationCount < 1) {
            throw new IllegalArgumentException("requestedObservationCount must be positive");
        }
        if (clusterId == null || clusterId.isBlank() || startedAt == null) {
            throw new IllegalArgumentException("clusterId and startedAt are required");
        }
        UUID id = UUID.randomUUID();
        String sql = """
                INSERT INTO investigations
                (investigation_id, capture_id, requested_observation_count, cluster_id, status,
                 created_at, started_at, completed_at, schema_version, product_version)
                VALUES (?, ?, ?, ?, 'IN_PROGRESS', ?, ?, NULL, ?, ?)
                """;
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, id.toString());
            statement.setString(2, captureId.toString());
            statement.setInt(3, requestedObservationCount);
            statement.setString(4, clusterId);
            Instant now = Instant.now();
            statement.setString(5, now.toString());
            statement.setString(6, startedAt.toString());
            statement.setInt(7, CURRENT_SCHEMA_VERSION);
            statement.setString(8, productVersion);
            statement.executeUpdate();
            return id;
        } catch (SQLException exception) {
            throw new PersistenceException("Could not create investigation", exception);
        }
    }

    /** Stores one complete raw snapshot. Observation indexes must be contiguous from zero. */
    public void appendObservation(UUID investigationId, int observationIndex,
                                  ClusterMetadataSnapshot snapshot) {
        Objects.requireNonNull(investigationId, "investigationId is required");
        Objects.requireNonNull(snapshot, "snapshot is required");
        if (observationIndex < 0) {
            throw new IllegalArgumentException("observationIndex cannot be negative");
        }
        String payload = codec.encodeSnapshot(snapshot);
        String sql = """
                INSERT INTO observations
                (investigation_id, observation_index, observed_at, payload_json, payload_sha256)
                SELECT ?, ?, ?, ?, ?
                WHERE EXISTS (
                    SELECT 1 FROM investigations
                    WHERE investigation_id = ? AND cluster_id = ? AND status = 'IN_PROGRESS'
                )
                """;
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                acquireWriteLock(connection, investigationId, snapshot.clusterId());
                int count;
                try (PreparedStatement query = connection.prepareStatement(
                        "SELECT COUNT(*) FROM observations WHERE investigation_id = ?")) {
                    query.setString(1, investigationId.toString());
                    try (ResultSet result = query.executeQuery()) {
                        count = result.getInt(1);
                    }
                }
                if (count != observationIndex) {
                    throw new PersistenceException("Observation index must be the next contiguous index");
                }
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, investigationId.toString());
                    statement.setInt(2, observationIndex);
                    statement.setString(3, snapshot.observedAt().toString());
                    statement.setString(4, payload);
                    statement.setString(5, observationHash(investigationId, observationIndex, snapshot.observedAt(), payload));
                    statement.setString(6, investigationId.toString());
                    statement.setString(7, snapshot.clusterId());
                    if (statement.executeUpdate() != 1) {
                        throw new PersistenceException(
                                "Investigation does not exist, is not active, or has a different cluster ID");
                    }
                }
                connection.commit();
            } catch (RuntimeException | SQLException exception) {
                connection.rollback();
                throw exception;
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not store observation", exception);
        }
    }

    /** Stores the reconstructed timeline in one transaction. */
    public void persistTimeline(UUID investigationId, RecoveryTimeline timeline) {
        Objects.requireNonNull(investigationId, "investigationId is required");
        Objects.requireNonNull(timeline, "timeline is required");
        String clusterId = findClusterId(investigationId);
        if (!clusterId.equals(timeline.clusterId())) {
            throw new PersistenceException("Timeline belongs to a different Kafka cluster");
        }
        String sql = """
                INSERT INTO timeline_entries
                (investigation_id, sequence, observation_index, entry_type, observed_at,
                 occurred_at, ordering_confidence, payload_json, payload_sha256)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                requireInProgress(connection, investigationId);
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    for (RecoveryTimelineEntry entry : timeline.entries()) {
                        requireObservation(connection, investigationId, entry.observationIndex(),
                                entry.observedAt());
                        String payload = codec.encodeTimelineEntry(entry);
                        statement.setString(1, investigationId.toString());
                        statement.setLong(2, entry.sequence());
                        statement.setInt(3, entry.observationIndex());
                        statement.setString(4, entry.type().name());
                        statement.setString(5, entry.observedAt().toString());
                        statement.setString(6, entry.occurredAt() == null
                                ? null : entry.occurredAt().toString());
                        statement.setString(7, entry.orderingConfidence().name());
                        statement.setString(8, payload);
                        statement.setString(9, timelineHash(investigationId, entry, payload));
                        statement.addBatch();
                    }
                    statement.executeBatch();
                }
                connection.commit();
            } catch (RuntimeException | SQLException exception) {
                connection.rollback();
                throw exception;
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not persist recovery timeline", exception);
        }
    }

    /** Appends one poll attempt before or after cluster identity is known. */
    public void appendPollAttempt(UUID captureId, ObservationPollAttempt attempt) {
        Objects.requireNonNull(captureId, "captureId is required");
        Objects.requireNonNull(attempt, "attempt is required");
        String payload = codec.encodePollAttempt(attempt);
        String sql = """
                INSERT INTO poll_attempts
                (capture_id, attempt_index, started_at, completed_at, payload_json, payload_sha256)
                VALUES (?, ?, ?, ?, ?, ?)
                """;
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, captureId.toString());
            statement.setInt(2, attempt.attemptIndex());
            statement.setString(3, attempt.startedAt().toString());
            statement.setString(4, attempt.completedAt().toString());
            statement.setString(5, payload);
            statement.setString(6, sha256(captureId + "|" + attempt.attemptIndex() + "|"
                    + attempt.startedAt() + "|" + attempt.completedAt() + "|" + payload));
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new PersistenceException("Could not store poll attempt", exception);
        }
    }

    /** Loads poll attempts in deterministic index order and verifies each stored hash. */
    public List<ObservationPollAttempt> loadPollAttempts(UUID captureId) {
        Objects.requireNonNull(captureId, "captureId is required");
        List<ObservationPollAttempt> attempts = new ArrayList<>();
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT attempt_index, started_at, completed_at, payload_json, payload_sha256
                     FROM poll_attempts WHERE capture_id = ? ORDER BY attempt_index
                     """)) {
            statement.setString(1, captureId.toString());
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String payload = result.getString("payload_json");
                    String actual = sha256(captureId + "|" + result.getInt("attempt_index") + "|"
                            + result.getString("started_at") + "|" + result.getString("completed_at")
                            + "|" + payload);
                    String expected = result.getString("payload_sha256");
                    if (!MessageDigest.isEqual(
                            expected.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                            actual.getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
                        throw new PersistenceException("Poll attempt evidence integrity check failed");
                    }
                    ObservationPollAttempt attempt = codec.decodePollAttempt(payload);
                    if (attempt.attemptIndex() != result.getInt("attempt_index")) {
                        throw new PersistenceException("Poll attempt index does not match its payload");
                    }
                    attempts.add(attempt);
                }
            }
            return List.copyOf(attempts);
        } catch (SQLException exception) {
            throw new PersistenceException("Could not load poll attempts", exception);
        }
    }

    /** Verifies all stored observation and timeline payload hashes for one investigation. */
    public void verifyIntegrity(UUID investigationId) {
        Objects.requireNonNull(investigationId, "investigationId is required");
        findInvestigation(investigationId);
        try (Connection connection = openConnection()) {
            verifyTable(connection, investigationId, "observations");
            verifyTable(connection, investigationId, "timeline_entries");
        } catch (SQLException exception) {
            throw new PersistenceException("Could not verify evidence integrity", exception);
        }
    }

    /** Completes an investigation only after all stored evidence passes integrity checks. */
    public void completeInvestigation(UUID investigationId, Instant completedAt) {
        Objects.requireNonNull(completedAt, "completedAt is required");
        String sql = """
                UPDATE investigations
                SET status = 'COMPLETED', completed_at = ?
                WHERE investigation_id = ? AND status = 'IN_PROGRESS'
                  AND EXISTS (SELECT 1 FROM observations WHERE investigation_id = ?)
                  AND EXISTS (SELECT 1 FROM timeline_entries WHERE investigation_id = ?)
                """;
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                // Acquire the SQLite write lock before verification. This prevents
                // another writer from appending evidence between verification and completion.
                try (PreparedStatement lock = connection.prepareStatement(
                        "UPDATE investigations SET product_version = product_version "
                                + "WHERE investigation_id = ? AND status = 'IN_PROGRESS'")) {
                    lock.setString(1, investigationId.toString());
                    if (lock.executeUpdate() != 1) {
                        throw new PersistenceException("Investigation is not active");
                    }
                }
                verifyTable(connection, investigationId, "observations");
                verifyTable(connection, investigationId, "timeline_entries");
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, completedAt.toString());
                    statement.setString(2, investigationId.toString());
                    statement.setString(3, investigationId.toString());
                    statement.setString(4, investigationId.toString());
                    if (statement.executeUpdate() != 1) {
                        throw new PersistenceException(
                                "Investigation cannot be completed: evidence may be missing");
                    }
                }
                connection.commit();
            } catch (RuntimeException | SQLException exception) {
                connection.rollback();
                throw exception;
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not complete investigation", exception);
        }
    }

    /**
     * Marks all investigations left active by a previous process as interrupted.
     * Call once during application startup before accepting new investigations.
     */
    public int recoverInterruptedInvestigations() {
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     UPDATE investigations SET status = 'INTERRUPTED'
                     WHERE status = 'IN_PROGRESS'
                     """)) {
            return statement.executeUpdate();
        } catch (SQLException exception) {
            throw new PersistenceException("Could not mark interrupted investigations", exception);
        }
    }

    /** Marks one active investigation interrupted during an orderly shutdown. */
    public boolean interruptInvestigation(UUID investigationId) {
        Objects.requireNonNull(investigationId, "investigationId is required");
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     UPDATE investigations SET status = 'INTERRUPTED'
                     WHERE investigation_id = ? AND status = 'IN_PROGRESS'
                     """)) {
            statement.setString(1, investigationId.toString());
            return statement.executeUpdate() == 1;
        } catch (SQLException exception) {
            throw new PersistenceException("Could not mark investigation interrupted", exception);
        }
    }

    /** Loads and verifies every raw snapshot for an investigation. */
    public List<ClusterMetadataSnapshot> loadObservations(UUID investigationId) {
        findInvestigation(investigationId);
        verifyTableForRead(investigationId, "observations");
        List<ClusterMetadataSnapshot> snapshots = new ArrayList<>();
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT payload_json FROM observations
                     WHERE investigation_id = ? ORDER BY observation_index
                     """)) {
            statement.setString(1, investigationId.toString());
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    snapshots.add(codec.decodeSnapshot(result.getString("payload_json")));
                }
            }
            return List.copyOf(snapshots);
        } catch (SQLException exception) {
            throw new PersistenceException("Could not load observations", exception);
        }
    }

    /** Loads and verifies the reconstructed timeline for an investigation. */
    public RecoveryTimeline loadTimeline(UUID investigationId) {
        InvestigationMetadata metadata = findInvestigation(investigationId);
        verifyIntegrity(investigationId);
        Map<Integer, ClusterMetadataSnapshot> snapshots = new HashMap<>();
        List<ClusterMetadataSnapshot> observations = loadObservations(investigationId);
        for (int index = 0; index < observations.size(); index++) {
            snapshots.put(index, observations.get(index));
        }

        List<RecoveryTimelineEntry> entries = new ArrayList<>();
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT sequence, observation_index, entry_type, payload_json
                     FROM timeline_entries WHERE investigation_id = ? ORDER BY sequence
                     """)) {
            statement.setString(1, investigationId.toString());
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String payload = result.getString("payload_json");
                    int observationIndex = result.getInt("observation_index");
                    if ("SNAPSHOT".equals(result.getString("entry_type"))) {
                        ClusterMetadataSnapshot snapshot = snapshots.get(observationIndex);
                        if (snapshot == null) {
                            throw new PersistenceException("Timeline refers to a missing observation");
                        }
                        entries.add(codec.decodeSnapshotTimelineEntry(payload, snapshot));
                    } else {
                        entries.add(codec.decodeTimelineEntry(payload));
                    }
                }
            }
            return new RecoveryTimeline(metadata.clusterId(), entries);
        } catch (SQLException exception) {
            throw new PersistenceException("Could not load recovery timeline", exception);
        }
    }

    private void verifyTableForRead(UUID investigationId, String table) {
        try (Connection connection = openConnection()) {
            verifyTable(connection, investigationId, table);
        } catch (SQLException exception) {
            throw new PersistenceException("Could not verify evidence before reading", exception);
        }
    }

    public InvestigationMetadata findInvestigation(UUID investigationId) {
        String sql = """
                SELECT investigation_id, capture_id, requested_observation_count,
                       cluster_id, status, created_at, started_at,
                       completed_at, schema_version, product_version
                FROM investigations WHERE investigation_id = ?
                """;
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, investigationId.toString());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new PersistenceException("Investigation was not found");
                }
                String completedAt = result.getString("completed_at");
                return new InvestigationMetadata(
                        UUID.fromString(result.getString("investigation_id")),
                        result.getString("capture_id") == null ? null
                                : UUID.fromString(result.getString("capture_id")),
                        result.getObject("requested_observation_count") == null ? null
                                : ((Number) result.getObject("requested_observation_count")).intValue(),
                        result.getString("cluster_id"),
                        InvestigationStatus.valueOf(result.getString("status")),
                        Instant.parse(result.getString("created_at")),
                        Instant.parse(result.getString("started_at")),
                        completedAt == null ? null : Instant.parse(completedAt),
                        result.getInt("schema_version"),
                        result.getString("product_version"));
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not retrieve investigation", exception);
        }
    }

    Connection openConnection() throws SQLException {
        Connection connection = DriverManager.getConnection(jdbcUrl);
        try (Statement statement = connection.createStatement()) {
            statement.execute("PRAGMA foreign_keys = ON");
            statement.execute("PRAGMA busy_timeout = 5000");
            statement.execute("PRAGMA synchronous = FULL");
        } catch (SQLException exception) {
            try {
                connection.close();
            } catch (SQLException suppressed) {
                exception.addSuppressed(suppressed);
            }
            throw exception;
        }
        return connection;
    }

    private String findClusterId(UUID investigationId) {
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT cluster_id FROM investigations WHERE investigation_id = ?")) {
            statement.setString(1, investigationId.toString());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new PersistenceException("Investigation was not found");
                }
                return result.getString(1);
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not read investigation", exception);
        }
    }

    private static void requireInProgress(Connection connection, UUID investigationId)
            throws SQLException {
        // A no-op UPDATE takes SQLite's write lock before dependent reads, avoiding
        // deferred-transaction upgrade failures under concurrent writers.
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE investigations SET product_version = product_version "
                        + "WHERE investigation_id = ? AND status = 'IN_PROGRESS'")) {
            statement.setString(1, investigationId.toString());
            if (statement.executeUpdate() != 1) {
                throw new PersistenceException("Investigation is not active");
            }
        }
    }

    private static void acquireWriteLock(Connection connection, UUID investigationId,
                                         String clusterId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE investigations SET product_version = product_version "
                        + "WHERE investigation_id = ? AND cluster_id = ? AND status = 'IN_PROGRESS'")) {
            statement.setString(1, investigationId.toString());
            statement.setString(2, clusterId);
            if (statement.executeUpdate() != 1) {
                throw new PersistenceException(
                        "Investigation does not exist, is not active, or has a different cluster ID");
            }
        }
    }

    private static void requireObservation(Connection connection, UUID investigationId,
                                           int observationIndex, Instant observedAt)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT observed_at FROM observations
                WHERE investigation_id = ? AND observation_index = ?
                """)) {
            statement.setString(1, investigationId.toString());
            statement.setInt(2, observationIndex);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next() || !observedAt.toString().equals(result.getString(1))) {
                    throw new PersistenceException(
                            "Timeline entry does not match a stored observation");
                }
            }
        }
    }

    private void verifyTable(Connection connection, UUID investigationId, String table)
            throws SQLException {
        if (!table.equals("observations") && !table.equals("timeline_entries")) {
            throw new IllegalArgumentException("Unsupported evidence table");
        }
        String sql = table.equals("observations")
                ? "SELECT observation_index, observed_at, payload_json, payload_sha256 "
                    + "FROM observations WHERE investigation_id = ?"
                : "SELECT sequence, observation_index, entry_type, observed_at, occurred_at, "
                    + "ordering_confidence, payload_json, payload_sha256 "
                    + "FROM timeline_entries WHERE investigation_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, investigationId.toString());
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String payload = result.getString("payload_json");
                    String expected = result.getString("payload_sha256");
                    String actual;
                    if (table.equals("observations")) {
                        actual = observationHash(investigationId, result.getInt("observation_index"),
                                Instant.parse(result.getString("observed_at")), payload);
                    } else {
                        actual = timelineHash(
                                investigationId, result.getLong("sequence"),
                                result.getInt("observation_index"),
                                result.getString("entry_type"),
                                Instant.parse(result.getString("observed_at")),
                                result.getString("occurred_at") == null ? null
                                        : Instant.parse(result.getString("occurred_at")),
                                result.getString("ordering_confidence"),
                                payload);
                    }
                    if (!MessageDigest.isEqual(
                            expected.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                            actual.getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
                        throw new PersistenceException("Evidence integrity check failed in " + table);
                    }
                }
            }
        }
    }

    static String observationHash(UUID investigationId, int index,
                                   Instant observedAt, String payload) {
        return sha256(investigationId + "|" + index + "|" + observedAt + "|" + payload);
    }

    static String timelineHash(UUID investigationId,
                               RecoveryTimelineEntry entry, String payload) {
        return timelineHash(investigationId, entry.sequence(), entry.observationIndex(),
                entry.type().name(), entry.observedAt(), entry.occurredAt(),
                entry.orderingConfidence().name(), payload);
    }

    static String timelineHash(UUID investigationId, long sequence, int observationIndex,
                               String type, Instant observedAt, Instant occurredAt,
                               String confidence, String payload) {
        return sha256(investigationId + "|" + sequence + "|" + observationIndex + "|" + type
                + "|" + observedAt + "|" + (occurredAt == null ? "" : occurredAt)
                + "|" + confidence + "|" + payload);
    }

    static String pollAttemptHash(UUID captureId, int attemptIndex, Instant startedAt,
                                  Instant completedAt, String payload) {
        return sha256(captureId + "|" + attemptIndex + "|" + startedAt + "|"
                + completedAt + "|" + payload);
    }

    static String sha256(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    /**
     * Appends an audit event. Diagnostic detail is redacted before storage so
     * credentials and sensitive configuration values are never retained.
     */
    public long appendAuditEvent(String actor, AuditEvent.AuditAction action,
                                 String resourceType, String resourceId,
                                 AuditEvent.AuditOutcome outcome, String detail) {
        if (actor == null || actor.isBlank()) {
            throw new IllegalArgumentException("actor cannot be blank");
        }
        Objects.requireNonNull(action, "action is required");
        if (resourceType == null || resourceType.isBlank()) {
            throw new IllegalArgumentException("resourceType cannot be blank");
        }
        Objects.requireNonNull(outcome, "outcome is required");
        String safeDetail = detail == null ? null : SensitiveValueRedactor.redactText(detail);
        String sql = """
                INSERT INTO audit_events
                (occurred_at, actor, action, resource_type, resource_id, outcome, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """;
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(
                     sql, Statement.RETURN_GENERATED_KEYS)) {
            statement.setString(1, Instant.now().toString());
            statement.setString(2, actor.trim());
            statement.setString(3, action.name());
            statement.setString(4, resourceType);
            statement.setString(5, resourceId);
            statement.setString(6, outcome.name());
            statement.setString(7, safeDetail);
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new PersistenceException("Could not read audit event ID");
                }
                return keys.getLong(1);
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not append audit event", exception);
        }
    }

    /** Loads audit events in append order. */
    public List<AuditEvent> listAuditEvents() {
        List<AuditEvent> events = new ArrayList<>();
        String sql = """
                SELECT event_id, occurred_at, actor, action, resource_type,
                       resource_id, outcome, detail
                FROM audit_events ORDER BY event_id
                """;
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                events.add(new AuditEvent(
                        result.getLong("event_id"),
                        Instant.parse(result.getString("occurred_at")),
                        result.getString("actor"),
                        AuditEvent.AuditAction.valueOf(result.getString("action")),
                        result.getString("resource_type"),
                        result.getString("resource_id"),
                        AuditEvent.AuditOutcome.valueOf(result.getString("outcome")),
                        result.getString("detail")));
            }
            return List.copyOf(events);
        } catch (SQLException exception) {
            throw new PersistenceException("Could not load audit events", exception);
        }
    }

    public Path databasePath() {
        return databasePath;
    }
}
