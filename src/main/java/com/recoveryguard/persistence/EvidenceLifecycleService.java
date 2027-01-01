package com.recoveryguard.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.security.EvidenceEncryption;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Evidence lifecycle operations: portable verified export/import, controlled
 * deletion, retention cleanup, online backup/restore, and audit records.
 *
 * <p>Exports contain the stored payloads and hashes plus a manifest digest.
 * Hashes detect accidental or unauthorized modification of the exported data;
 * they are not a digital signature and do not authenticate the source.</p>
 */
public final class EvidenceLifecycleService {
    public static final String EXPORT_FORMAT = "recoveryguard-evidence-export";
    public static final int EXPORT_FORMAT_VERSION = 1;
    public static final int MAX_EXPORT_BYTES = 64 * 1024 * 1024;
    private static final String HASH_ALGORITHM = "SHA-256";

    private final SQLiteEvidenceStore store;
    private final ObjectMapper mapper = new ObjectMapper();

    public EvidenceLifecycleService(SQLiteEvidenceStore store) {
        this.store = Objects.requireNonNull(store, "store is required");
    }

    // ------------------------------------------------------------------
    // Export and verification
    // ------------------------------------------------------------------

    public ExportVerification exportInvestigation(UUID investigationId, Path output) {
        byte[] bytes = exportBytes(investigationId);
        writeFile(output, bytes);
        return verifyExport(output);
    }

    public ExportVerification exportInvestigationEncrypted(UUID investigationId, Path output,
                                                           char[] passphrase) {
        byte[] bytes = exportBytes(investigationId);
        byte[] encrypted = EvidenceEncryption.encrypt(bytes, passphrase);
        writeFile(output, encrypted);
        return verifyExport(output, passphrase);
    }

    public byte[] exportBytes(UUID investigationId) {
        Objects.requireNonNull(investigationId, "investigationId is required");
        InvestigationMetadata metadata = store.findInvestigation(investigationId);
        ExportInvestigation investigation = new ExportInvestigation(
                metadata.investigationId().toString(),
                metadata.captureId() == null ? null : metadata.captureId().toString(),
                metadata.requestedObservationCount(),
                metadata.clusterId(),
                metadata.status().name(),
                metadata.createdAt().toString(),
                metadata.startedAt().toString(),
                metadata.completedAt() == null ? null : metadata.completedAt().toString(),
                metadata.schemaVersion(),
                metadata.productVersion());
        List<ExportPollAttempt> polls = new ArrayList<>();
        List<ExportObservation> observations = new ArrayList<>();
        List<ExportTimelineEntry> timeline = new ArrayList<>();
        try (Connection connection = store.openConnection()) {
            connection.setAutoCommit(false);
            if (metadata.captureId() != null) {
                try (PreparedStatement query = connection.prepareStatement("""
                        SELECT capture_id, attempt_index, started_at, completed_at,
                               payload_json, payload_sha256
                        FROM poll_attempts WHERE capture_id = ? ORDER BY attempt_index
                        """)) {
                    query.setString(1, metadata.captureId().toString());
                    try (ResultSet result = query.executeQuery()) {
                        while (result.next()) {
                            String payload = result.getString("payload_json");
                            String expected = result.getString("payload_sha256");
                            UUID captureId = UUID.fromString(result.getString("capture_id"));
                            int attemptIndex = result.getInt("attempt_index");
                            Instant startedAt = Instant.parse(result.getString("started_at"));
                            Instant completedAt = Instant.parse(result.getString("completed_at"));
                            verifyHash(expected, SQLiteEvidenceStore.pollAttemptHash(
                                    captureId, attemptIndex, startedAt, completedAt, payload),
                                    "poll attempt");
                            polls.add(new ExportPollAttempt(captureId.toString(), attemptIndex,
                                    startedAt.toString(), completedAt.toString(), payload, expected));
                        }
                    }
                }
            }
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT investigation_id, observation_index, observed_at,
                           payload_json, payload_sha256
                    FROM observations WHERE investigation_id = ? ORDER BY observation_index
                    """)) {
                query.setString(1, investigationId.toString());
                try (ResultSet result = query.executeQuery()) {
                    while (result.next()) {
                        String payload = result.getString("payload_json");
                        String expected = result.getString("payload_sha256");
                        int index = result.getInt("observation_index");
                        Instant observedAt = Instant.parse(result.getString("observed_at"));
                        verifyHash(expected, SQLiteEvidenceStore.observationHash(
                                investigationId, index, observedAt, payload), "observation");
                        observations.add(new ExportObservation(investigationId.toString(),
                                index, observedAt.toString(), payload, expected));
                    }
                }
            }
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT investigation_id, sequence, observation_index, entry_type,
                           observed_at, occurred_at, ordering_confidence,
                           payload_json, payload_sha256
                    FROM timeline_entries WHERE investigation_id = ? ORDER BY sequence
                    """)) {
                query.setString(1, investigationId.toString());
                try (ResultSet result = query.executeQuery()) {
                    while (result.next()) {
                        String payload = result.getString("payload_json");
                        String expected = result.getString("payload_sha256");
                        long sequence = result.getLong("sequence");
                        int observationIndex = result.getInt("observation_index");
                        String entryType = result.getString("entry_type");
                        Instant observedAt = Instant.parse(result.getString("observed_at"));
                        String occurredText = result.getString("occurred_at");
                        Instant occurredAt = occurredText == null ? null : Instant.parse(occurredText);
                        String confidence = result.getString("ordering_confidence");
                        verifyHash(expected, SQLiteEvidenceStore.timelineHash(
                                investigationId, sequence, observationIndex, entryType,
                                observedAt, occurredAt, confidence, payload), "timeline entry");
                        timeline.add(new ExportTimelineEntry(investigationId.toString(),
                                sequence, observationIndex, entryType, observedAt.toString(),
                                occurredText, confidence, payload, expected));
                    }
                }
            }
            connection.commit();
        } catch (SQLException exception) {
            throw new PersistenceException("Could not read evidence for export", exception);
        }
        List<ExportPollAttempt> sortedPolls = polls.stream()
                .sorted(Comparator.comparingInt(ExportPollAttempt::attemptIndex)).toList();
        List<ExportObservation> sortedObservations = observations.stream()
                .sorted(Comparator.comparingInt(ExportObservation::observationIndex)).toList();
        List<ExportTimelineEntry> sortedTimeline = timeline.stream()
                .sorted(Comparator.comparingLong(ExportTimelineEntry::sequence)).toList();
        ExportBundle unsigned = new ExportBundle(EXPORT_FORMAT, EXPORT_FORMAT_VERSION,
                Instant.now().toString(), metadata.productVersion(),
                SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION, investigation,
                sortedPolls, sortedObservations, sortedTimeline, null);
        String digest = manifestDigest(unsigned);
        int recordCount = sortedPolls.size() + sortedObservations.size() + sortedTimeline.size() + 1;
        ExportBundle bundle = new ExportBundle(EXPORT_FORMAT, EXPORT_FORMAT_VERSION,
                unsigned.exportedAt(), unsigned.productVersion(), unsigned.sourceSchemaVersion(),
                investigation, sortedPolls, sortedObservations, sortedTimeline,
                new ExportManifest(HASH_ALGORITHM, recordCount, digest));
        try {
            return mapper.writeValueAsBytes(bundle);
        } catch (IOException exception) {
            throw new PersistenceException("Could not serialize evidence export", exception);
        }
    }

    public ExportVerification verifyExport(Path input) {
        return verifyExport(input, null);
    }

    public ExportVerification verifyExport(Path input, char[] passphrase) {
        DownloadedExport downloaded = readExport(input, passphrase);
        ExportBundle bundle = downloaded.bundle();
        validateBundle(bundle);
        return new ExportVerification(input.toAbsolutePath().normalize(),
                downloaded.encrypted(), bundle.investigation().investigationId(),
                bundle.investigation().captureId(), bundle.pollAttempts().size(),
                bundle.observations().size(), bundle.timelineEntries().size(),
                bundle.manifest().sha256(), downloaded.bytesLength());
    }

    private DownloadedExport readExport(Path input, char[] passphrase) {
        Objects.requireNonNull(input, "export path is required");
        byte[] raw;
        try {
            long size = Files.size(input);
            if (size > MAX_EXPORT_BYTES) {
                throw new PersistenceException("Evidence export exceeds the supported size limit");
            }
            raw = Files.readAllBytes(input);
        } catch (IOException exception) {
            throw new PersistenceException("Could not read evidence export", exception);
        }
        boolean encrypted = EvidenceEncryption.isEncrypted(raw);
        byte[] jsonBytes = raw;
        if (encrypted) {
            if (passphrase == null) {
                throw new PersistenceException("Evidence export is encrypted; a decryption key is required");
            }
            try {
                jsonBytes = EvidenceEncryption.decrypt(raw, passphrase);
            } catch (EvidenceEncryption.EvidenceEncryptionException exception) {
                throw new PersistenceException("Encrypted evidence export could not be decrypted: "
                        + exception.getMessage(), exception);
            } catch (IllegalArgumentException exception) {
                throw new PersistenceException("Invalid decryption key material", exception);
            }
        }
        if (jsonBytes.length > MAX_EXPORT_BYTES) {
            throw new PersistenceException("Evidence export exceeds the supported size limit");
        }
        ExportBundle bundle;
        try {
            bundle = mapper.readValue(jsonBytes, ExportBundle.class);
        } catch (IOException | RuntimeException exception) {
            throw new PersistenceException("Evidence export is not valid JSON in the supported format");
        }
        if (bundle == null) {
            throw new PersistenceException("Evidence export is empty");
        }
        return new DownloadedExport(bundle, encrypted, raw.length);
    }

    private void validateBundle(ExportBundle bundle) {
        if (!EXPORT_FORMAT.equals(bundle.exportFormat())
                || bundle.formatVersion() != EXPORT_FORMAT_VERSION) {
            throw new PersistenceException("Unsupported evidence export format or version");
        }
        if (bundle.manifest() == null
                || !HASH_ALGORITHM.equals(bundle.manifest().algorithm())
                || bundle.manifest().sha256() == null
                || bundle.investigation() == null) {
            throw new PersistenceException("Evidence export manifest is missing or unsupported");
        }
        if (bundle.pollAttempts() == null || bundle.observations() == null
                || bundle.timelineEntries() == null) {
            throw new PersistenceException("Evidence export record lists are incomplete");
        }
        if (bundle.sourceSchemaVersion() < SQLiteEvidenceStore.MIN_SUPPORTED_SCHEMA_VERSION
                || bundle.sourceSchemaVersion() > SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION) {
            throw new PersistenceException("Evidence export source schema version is not supported");
        }
        if (bundle.investigation().schemaVersion() < SQLiteEvidenceStore.MIN_SUPPORTED_SCHEMA_VERSION
                || bundle.investigation().schemaVersion() > SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION) {
            throw new PersistenceException("Evidence export investigation schema version is not supported");
        }
        try {
            UUID investigationId = UUID.fromString(bundle.investigation().investigationId());
            UUID captureId = bundle.investigation().captureId() == null ? null
                    : UUID.fromString(bundle.investigation().captureId());
            Instant.parse(bundle.exportedAt());
            if (bundle.investigation().requestedObservationCount() != null
                    && bundle.investigation().requestedObservationCount() < 1) {
                throw new IllegalArgumentException("requested observation count is not positive");
            }
            int previousAttempt = -1;
            for (ExportPollAttempt poll : bundle.pollAttempts()) {
                if (captureId == null || !captureId.toString().equals(poll.captureId())) {
                    throw new IllegalArgumentException("poll attempt capture ID does not match");
                }
                if (poll.attemptIndex() <= previousAttempt) {
                    throw new IllegalArgumentException("poll attempts are not strictly ordered");
                }
                previousAttempt = poll.attemptIndex();
                String actual = SQLiteEvidenceStore.pollAttemptHash(
                        UUID.fromString(poll.captureId()), poll.attemptIndex(),
                        Instant.parse(poll.startedAt()), Instant.parse(poll.completedAt()),
                        poll.payloadJson());
                verifyHash(poll.payloadSha256(), actual, "poll attempt export record");
            }
            int previousObservation = -1;
            for (ExportObservation observation : bundle.observations()) {
                if (!investigationId.toString().equals(observation.investigationId())) {
                    throw new IllegalArgumentException("observation investigation ID does not match");
                }
                if (observation.observationIndex() != previousObservation + 1) {
                    throw new IllegalArgumentException("observations are not contiguous");
                }
                previousObservation = observation.observationIndex();
                String actual = SQLiteEvidenceStore.observationHash(investigationId,
                        observation.observationIndex(), Instant.parse(observation.observedAt()),
                        observation.payloadJson());
                verifyHash(observation.payloadSha256(), actual, "observation export record");
            }
            long previousSequence = 0;
            for (ExportTimelineEntry entry : bundle.timelineEntries()) {
                if (!investigationId.toString().equals(entry.investigationId())
                        || entry.sequence() <= previousSequence) {
                    throw new IllegalArgumentException("timeline export records are not ordered");
                }
                previousSequence = entry.sequence();
                if (entry.observationIndex() < 0 || entry.observationIndex() > previousObservation) {
                    throw new IllegalArgumentException("timeline entry refers to an unknown observation");
                }
                Instant occurredAt = entry.occurredAt() == null ? null : Instant.parse(entry.occurredAt());
                String actual = SQLiteEvidenceStore.timelineHash(investigationId, entry.sequence(),
                        entry.observationIndex(), entry.entryType(),
                        Instant.parse(entry.observedAt()), occurredAt,
                        entry.orderingConfidence(), entry.payloadJson());
                verifyHash(entry.payloadSha256(), actual, "timeline export record");
            }
            ExportBundle unsigned = new ExportBundle(bundle.exportFormat(), bundle.formatVersion(),
                    bundle.exportedAt(), bundle.productVersion(), bundle.sourceSchemaVersion(),
                    bundle.investigation(), bundle.pollAttempts(), bundle.observations(),
                    bundle.timelineEntries(), null);
            String actualManifest = manifestDigest(unsigned);
            verifyHash(bundle.manifest().sha256(), actualManifest, "export manifest");
            int count = bundle.pollAttempts().size() + bundle.observations().size()
                    + bundle.timelineEntries().size() + 1;
            if (bundle.manifest().recordCount() != count) {
                throw new PersistenceException("Evidence export manifest record count does not match");
            }
        } catch (PersistenceException exception) {
            throw exception;
        } catch (RuntimeException exception) {
            throw new PersistenceException("Evidence export validation failed: "
                    + (exception.getMessage() == null ? exception.getClass().getSimpleName()
                    : exception.getMessage()));
        }
    }

    // ------------------------------------------------------------------
    // Import
    // ------------------------------------------------------------------

    public UUID importExport(Path input, Path targetDatabase, String productVersion,
                             char[] passphrase) {
        Objects.requireNonNull(targetDatabase, "targetDatabase is required");
        if (productVersion == null || productVersion.isBlank()) {
            throw new IllegalArgumentException("productVersion cannot be blank");
        }
        ExportBundle bundle = readExport(input, passphrase).bundle();
        validateBundle(bundle);
        SQLiteEvidenceStore target = new SQLiteEvidenceStore(targetDatabase, productVersion);
        target.initialize();
        UUID investigationId = UUID.fromString(bundle.investigation().investigationId());
        UUID captureId = bundle.investigation().captureId() == null ? null
                : UUID.fromString(bundle.investigation().captureId());
        try (Connection connection = target.openConnection()) {
            connection.setAutoCommit(false);
            try {
                try (PreparedStatement check = connection.prepareStatement(
                        "SELECT 1 FROM investigations WHERE investigation_id = ?")) {
                    check.setString(1, investigationId.toString());
                    try (ResultSet result = check.executeQuery()) {
                        if (result.next()) {
                            throw new PersistenceException(
                                    "Investigation already exists in the target database");
                        }
                    }
                }
                try (PreparedStatement insert = connection.prepareStatement("""
                        INSERT INTO investigations
                        (investigation_id, capture_id, requested_observation_count, cluster_id,
                         status, created_at, started_at, completed_at, schema_version, product_version)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """)) {
                    ExportInvestigation investigation = bundle.investigation();
                    insert.setString(1, investigation.investigationId());
                    insert.setString(2, investigation.captureId());
                    if (investigation.requestedObservationCount() == null) {
                        insert.setNull(3, java.sql.Types.INTEGER);
                    } else {
                        insert.setInt(3, investigation.requestedObservationCount());
                    }
                    insert.setString(4, investigation.clusterId());
                    insert.setString(5, investigation.status());
                    insert.setString(6, investigation.createdAt());
                    insert.setString(7, investigation.startedAt());
                    insert.setString(8, investigation.completedAt());
                    insert.setInt(9, SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION);
                    insert.setString(10, investigation.productVersion());
                    insert.executeUpdate();
                }
                if (!bundle.observations().isEmpty()) {
                    try (PreparedStatement insert = connection.prepareStatement("""
                            INSERT INTO observations
                            (investigation_id, observation_index, observed_at,
                             payload_json, payload_sha256)
                            VALUES (?, ?, ?, ?, ?)
                            """)) {
                        for (ExportObservation observation : bundle.observations()) {
                            insert.setString(1, observation.investigationId());
                            insert.setInt(2, observation.observationIndex());
                            insert.setString(3, observation.observedAt());
                            insert.setString(4, observation.payloadJson());
                            insert.setString(5, observation.payloadSha256());
                            insert.addBatch();
                        }
                        insert.executeBatch();
                    }
                }
                if (!bundle.timelineEntries().isEmpty()) {
                    try (PreparedStatement insert = connection.prepareStatement("""
                            INSERT INTO timeline_entries
                            (investigation_id, sequence, observation_index, entry_type,
                             observed_at, occurred_at, ordering_confidence,
                             payload_json, payload_sha256)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """)) {
                        for (ExportTimelineEntry entry : bundle.timelineEntries()) {
                            insert.setString(1, entry.investigationId());
                            insert.setLong(2, entry.sequence());
                            insert.setInt(3, entry.observationIndex());
                            insert.setString(4, entry.entryType());
                            insert.setString(5, entry.observedAt());
                            insert.setString(6, entry.occurredAt());
                            insert.setString(7, entry.orderingConfidence());
                            insert.setString(8, entry.payloadJson());
                            insert.setString(9, entry.payloadSha256());
                            insert.addBatch();
                        }
                        insert.executeBatch();
                    }
                }
                if (!bundle.pollAttempts().isEmpty()) {
                    try (PreparedStatement insert = connection.prepareStatement("""
                            INSERT INTO poll_attempts
                            (capture_id, attempt_index, started_at, completed_at,
                             payload_json, payload_sha256)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """)) {
                        for (ExportPollAttempt poll : bundle.pollAttempts()) {
                            insert.setString(1, poll.captureId());
                            insert.setInt(2, poll.attemptIndex());
                            insert.setString(3, poll.startedAt());
                            insert.setString(4, poll.completedAt());
                            insert.setString(5, poll.payloadJson());
                            insert.setString(6, poll.payloadSha256());
                            insert.addBatch();
                        }
                        insert.executeBatch();
                    }
                }
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                connection.rollback();
                throw exception;
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not import evidence export", exception);
        }
        verifyStoredEvidence(target, investigationId, captureId);
        target.appendAuditEvent("import", AuditEvent.AuditAction.IMPORT, "investigation",
                investigationId.toString(), AuditEvent.AuditOutcome.SUCCESS,
                "Imported verified export from " + input.getFileName());
        return investigationId;
    }

    // ------------------------------------------------------------------
    // Controlled deletion and retention
    // ------------------------------------------------------------------

    public DeletionResult deleteInvestigation(UUID investigationId, String actor) {
        Objects.requireNonNull(investigationId, "investigationId is required");
        String safeActor = requireActor(actor);
        InvestigationMetadata metadata = store.findInvestigation(investigationId);
        if (metadata.status() == InvestigationStatus.IN_PROGRESS) {
            throw new PersistenceException(
                    "Active investigation cannot be deleted; interrupt it or let recovery mark it INTERRUPTED");
        }
        int observations = 0;
        int timelineEntries = 0;
        int pollAttempts = 0;
        boolean pollsDeleted = false;
        try (Connection connection = store.openConnection()) {
            connection.setAutoCommit(false);
            try {
                try (Statement ignore = connection.createStatement()) {
                    ignore.execute("DROP TRIGGER IF EXISTS observations_no_delete");
                    ignore.execute("DROP TRIGGER IF EXISTS timeline_entries_no_delete");
                    ignore.execute("DROP TRIGGER IF EXISTS poll_attempts_no_delete");
                }
                try (PreparedStatement count = connection.prepareStatement(
                        "SELECT COUNT(*) FROM observations WHERE investigation_id = ?")) {
                    count.setString(1, investigationId.toString());
                    try (ResultSet result = count.executeQuery()) {
                        result.next();
                        observations = result.getInt(1);
                    }
                }
                try (PreparedStatement count = connection.prepareStatement(
                        "SELECT COUNT(*) FROM timeline_entries WHERE investigation_id = ?")) {
                    count.setString(1, investigationId.toString());
                    try (ResultSet result = count.executeQuery()) {
                        result.next();
                        timelineEntries = result.getInt(1);
                    }
                }
                try (PreparedStatement delete = connection.prepareStatement(
                        "DELETE FROM timeline_entries WHERE investigation_id = ?")) {
                    delete.setString(1, investigationId.toString());
                    delete.executeUpdate();
                }
                try (PreparedStatement delete = connection.prepareStatement(
                        "DELETE FROM observations WHERE investigation_id = ?")) {
                    delete.setString(1, investigationId.toString());
                    delete.executeUpdate();
                }
                if (metadata.captureId() != null) {
                    int otherInvestigations;
                    try (PreparedStatement query = connection.prepareStatement(
                            "SELECT COUNT(*) FROM investigations WHERE capture_id = ? AND investigation_id <> ?")) {
                        query.setString(1, metadata.captureId().toString());
                        query.setString(2, investigationId.toString());
                        try (ResultSet result = query.executeQuery()) {
                            result.next();
                            otherInvestigations = result.getInt(1);
                        }
                    }
                    if (otherInvestigations == 0) {
                        try (PreparedStatement count = connection.prepareStatement(
                                "SELECT COUNT(*) FROM poll_attempts WHERE capture_id = ?")) {
                            count.setString(1, metadata.captureId().toString());
                            try (ResultSet result = count.executeQuery()) {
                                result.next();
                                pollAttempts = result.getInt(1);
                            }
                        }
                        try (PreparedStatement delete = connection.prepareStatement(
                                "DELETE FROM poll_attempts WHERE capture_id = ?")) {
                            delete.setString(1, metadata.captureId().toString());
                            delete.executeUpdate();
                            pollsDeleted = true;
                        }
                    }
                }
                try (PreparedStatement delete = connection.prepareStatement(
                        "DELETE FROM investigations WHERE investigation_id = ?")) {
                    delete.setString(1, investigationId.toString());
                    int deleted = delete.executeUpdate();
                    if (deleted != 1) {
                        throw new PersistenceException("Investigation could not be deleted");
                    }
                }
                try (Statement restore = connection.createStatement()) {
                    restore.execute("""
                            CREATE TRIGGER observations_no_delete
                            BEFORE DELETE ON observations BEGIN
                                SELECT RAISE(ABORT, 'evidence observations are append-only');
                            END
                            """);
                    restore.execute("""
                            CREATE TRIGGER timeline_entries_no_delete
                            BEFORE DELETE ON timeline_entries BEGIN
                                SELECT RAISE(ABORT, 'timeline evidence is append-only');
                            END
                            """);
                    restore.execute("""
                            CREATE TRIGGER poll_attempts_no_delete
                            BEFORE DELETE ON poll_attempts BEGIN
                                SELECT RAISE(ABORT, 'poll attempt evidence is append-only');
                            END
                            """);
                }
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                connection.rollback();
                throw exception;
            }
        } catch (SQLException exception) {
            throw new PersistenceException("Could not delete investigation", exception);
        }
        store.appendAuditEvent(safeActor, AuditEvent.AuditAction.DELETE, "investigation",
                investigationId.toString(), AuditEvent.AuditOutcome.SUCCESS,
                "Deleted investigation; observations=" + observations
                        + ", timelineEntries=" + timelineEntries
                        + ", pollAttempts=" + pollAttempts
                        + ", pollLedgerDeleted=" + pollsDeleted);
        return new DeletionResult(investigationId, observations, timelineEntries,
                pollAttempts, pollsDeleted);
    }

    /**
     * Deletes eligible non-active investigations by age and retained count.
     * IN_PROGRESS investigations and explicitly held IDs are never eligible.
     */
    public CleanupResult cleanup(Instant now, Duration maxAge, int maxInvestigations,
                                 Set<UUID> heldInvestigationIds, String actor) {
        Objects.requireNonNull(now, "now is required");
        Objects.requireNonNull(maxAge, "maxAge is required");
        if (maxAge.isNegative()) {
            throw new IllegalArgumentException("maxAge cannot be negative");
        }
        if (maxInvestigations < 0) {
            throw new IllegalArgumentException("maxInvestigations cannot be negative");
        }
        Set<UUID> holds = heldInvestigationIds == null ? Set.of() : Set.copyOf(heldInvestigationIds);
        String safeActor = requireActor(actor);
        Instant cutoff = now.minus(maxAge);
        List<InvestigationMetadata> investigations = listInvestigations();
        List<UUID> deleted = new ArrayList<>();
        for (InvestigationMetadata metadata : investigations) {
            if (metadata.status() == InvestigationStatus.IN_PROGRESS
                    || holds.contains(metadata.investigationId())) {
                continue;
            }
            Instant reference = metadata.completedAt() == null
                    ? metadata.startedAt() : metadata.completedAt();
            if (!reference.isAfter(cutoff)) {
                deleteInvestigation(metadata.investigationId(), safeActor);
                deleted.add(metadata.investigationId());
            }
        }
        List<InvestigationMetadata> remaining = new ArrayList<>(listInvestigations());
        remaining.sort(Comparator.comparing(EvidenceLifecycleService::referenceTime).reversed());
        int excess = remaining.size() - maxInvestigations;
        if (excess > 0) {
            // Delete oldest eligible records until the retained count is within policy.
            List<InvestigationMetadata> oldestFirst = new ArrayList<>(remaining);
            oldestFirst.sort(Comparator.comparing(EvidenceLifecycleService::referenceTime));
            for (InvestigationMetadata metadata : oldestFirst) {
                if (excess <= 0) break;
                if (metadata.status() == InvestigationStatus.IN_PROGRESS
                        || holds.contains(metadata.investigationId())) {
                    continue;
                }
                deleteInvestigation(metadata.investigationId(), safeActor);
                deleted.add(metadata.investigationId());
                excess--;
            }
        }
        return new CleanupResult(cutoff, deleted);
    }

    private static Instant referenceTime(InvestigationMetadata metadata) {
        return metadata.completedAt() == null ? metadata.startedAt() : metadata.completedAt();
    }

    public List<InvestigationMetadata> listInvestigations() {
        List<InvestigationMetadata> investigations = new ArrayList<>();
        try (Connection connection = store.openConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT investigation_id, capture_id, requested_observation_count,
                            cluster_id, status, created_at, started_at,
                            completed_at, schema_version, product_version
                     FROM investigations ORDER BY created_at, investigation_id
                     """);
             ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                String completedAt = result.getString("completed_at");
                Object requested = result.getObject("requested_observation_count");
                investigations.add(new InvestigationMetadata(
                        UUID.fromString(result.getString("investigation_id")),
                        result.getString("capture_id") == null ? null
                                : UUID.fromString(result.getString("capture_id")),
                        requested == null ? null : ((Number) requested).intValue(),
                        result.getString("cluster_id"),
                        InvestigationStatus.valueOf(result.getString("status")),
                        Instant.parse(result.getString("created_at")),
                        Instant.parse(result.getString("started_at")),
                        completedAt == null ? null : Instant.parse(completedAt),
                        result.getInt("schema_version"),
                        result.getString("product_version")));
            }
            return List.copyOf(investigations);
        } catch (SQLException exception) {
            throw new PersistenceException("Could not list investigations", exception);
        }
    }

    // ------------------------------------------------------------------
    // Online backup and restore
    // ------------------------------------------------------------------

    public Path backup(Path destination, String actor) {
        Objects.requireNonNull(destination, "destination is required");
        String safeActor = requireActor(actor);
        Path dest = destination.toAbsolutePath().normalize();
        if (dest.equals(store.databasePath())) {
            throw new IllegalArgumentException("Backup destination must differ from the live database");
        }
        if (Files.exists(dest)) {
            throw new PersistenceException("Backup destination already exists");
        }
        try {
            Path parent = dest.getParent();
            if (parent != null) Files.createDirectories(parent);
            try (Connection connection = store.openConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("VACUUM INTO '" + sqlLiteral(dest.toString()) + "'");
            }
            restrictPermissions(dest);
            if (!databaseIntegrityOk(dest)) {
                throw new PersistenceException("Backup failed SQLite integrity check");
            }
            store.appendAuditEvent(safeActor, AuditEvent.AuditAction.BACKUP, "database",
                    store.databasePath().getFileName().toString(), AuditEvent.AuditOutcome.SUCCESS,
                    "Created online backup");
            return dest;
        } catch (SQLException exception) {
            throw new PersistenceException("Could not create online backup", exception);
        } catch (IOException exception) {
            throw new PersistenceException("Could not prepare backup destination", exception);
        }
    }

    public Path restore(Path backup, Path targetDatabase, String actor, String productVersion) {
        Objects.requireNonNull(backup, "backup is required");
        Objects.requireNonNull(targetDatabase, "targetDatabase is required");
        String safeActor = requireActor(actor);
        if (productVersion == null || productVersion.isBlank()) {
            throw new IllegalArgumentException("productVersion cannot be blank");
        }
        Path source = backup.toAbsolutePath().normalize();
        Path target = targetDatabase.toAbsolutePath().normalize();
        if (source.equals(target)) {
            throw new IllegalArgumentException("Backup and restore target must differ");
        }
        if (!Files.isRegularFile(source)) {
            throw new PersistenceException("Backup file does not exist");
        }
        if (!databaseIntegrityOk(source)) {
            throw new PersistenceException("Backup failed SQLite integrity check");
        }
        try {
            Path parent = target.getParent();
            if (parent != null) Files.createDirectories(parent);
            Path temp = Files.createTempFile(parent == null ? Path.of(".") : parent,
                    target.getFileName().toString(), ".restore");
            try {
                Files.copy(source, temp, StandardCopyOption.REPLACE_EXISTING);
                try {
                    Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING,
                            StandardCopyOption.ATOMIC_MOVE);
                } catch (java.nio.file.AtomicMoveNotSupportedException exception) {
                    Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
                }
                Files.deleteIfExists(sidecar(target, "-wal"));
                Files.deleteIfExists(sidecar(target, "-shm"));
            } finally {
                Files.deleteIfExists(temp);
            }
            restrictPermissions(target);
            if (!databaseIntegrityOk(target)) {
                throw new PersistenceException("Restored database failed SQLite integrity check");
            }
            SQLiteEvidenceStore restored = new SQLiteEvidenceStore(target, productVersion);
            restored.initialize();
            for (InvestigationMetadata metadata : new EvidenceLifecycleService(restored)
                    .listInvestigations()) {
                verifyStoredEvidence(restored, metadata.investigationId(), metadata.captureId());
            }
            restored.appendAuditEvent(safeActor, AuditEvent.AuditAction.RESTORE, "database",
                    target.getFileName().toString(), AuditEvent.AuditOutcome.SUCCESS,
                    "Restored database from verified backup");
            return target;
        } catch (IOException exception) {
            throw new PersistenceException("Could not restore backup", exception);
        }
    }

    private static void verifyStoredEvidence(SQLiteEvidenceStore target, UUID investigationId,
                                             UUID captureId) {
        target.verifyIntegrity(investigationId);
        target.loadObservations(investigationId);
        target.loadTimeline(investigationId);
        if (captureId != null) {
            target.loadPollAttempts(captureId);
        }
    }

    private static boolean databaseIntegrityOk(Path database) {
        String url = "jdbc:sqlite:" + database.toAbsolutePath().normalize();
        try (Connection connection = java.sql.DriverManager.getConnection(url);
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("PRAGMA integrity_check")) {
            return result.next() && "ok".equalsIgnoreCase(result.getString(1));
        } catch (SQLException exception) {
            return false;
        }
    }

    private static Path sidecar(Path database, String suffix) {
        return database.resolveSibling(database.getFileName().toString() + suffix);
    }

    private static String sqlLiteral(String value) {
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("path contains a NUL character");
        }
        return value.replace("'", "''");
    }

    // ------------------------------------------------------------------
    // Internal helpers
    // ------------------------------------------------------------------

    private String manifestDigest(ExportBundle unsignedBundle) {
        try {
            byte[] canonical = mapper.writeValueAsBytes(unsignedBundle);
            return HexFormat.of().formatHex(MessageDigest.getInstance(HASH_ALGORITHM)
                    .digest(canonical));
        } catch (IOException | java.security.NoSuchAlgorithmException exception) {
            throw new PersistenceException("Could not compute export manifest digest", exception);
        }
    }

    private static void verifyHash(String expected, String actual, String label) {
        if (expected == null || actual == null || !MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.US_ASCII),
                actual.getBytes(StandardCharsets.US_ASCII))) {
            throw new PersistenceException("Evidence integrity check failed for " + label);
        }
    }

    private static String requireActor(String actor) {
        if (actor == null || actor.isBlank()) {
            throw new IllegalArgumentException("actor cannot be blank");
        }
        return actor.trim();
    }

    private static void writeFile(Path output, byte[] bytes) {
        Objects.requireNonNull(output, "output path is required");
        Path target = output.toAbsolutePath().normalize();
        try {
            Path parent = target.getParent();
            if (parent != null) Files.createDirectories(parent);
            Path temp = Files.createTempFile(
                    parent == null ? Path.of(".") : parent, target.getFileName().toString(), ".tmp");
            try {
                Files.write(temp, bytes);
                restrictPermissions(temp);
                try {
                    Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING,
                            StandardCopyOption.ATOMIC_MOVE);
                } catch (java.nio.file.AtomicMoveNotSupportedException exception) {
                    Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
                }
                restrictPermissions(target);
            } finally {
                Files.deleteIfExists(temp);
            }
        } catch (IOException exception) {
            throw new PersistenceException("Could not write evidence export", exception);
        }
    }

    private static void restrictPermissions(Path path) {
        try {
            if (Files.getFileStore(path).supportsFileAttributeView("posix")) {
                Set<PosixFilePermission> permissions = new LinkedHashSet<>();
                permissions.add(PosixFilePermission.OWNER_READ);
                permissions.add(PosixFilePermission.OWNER_WRITE);
                Files.setPosixFilePermissions(path, permissions);
            }
        } catch (IOException | UnsupportedOperationException ignored) {
            // Non-POSIX filesystems rely on operator-managed ACLs.
        }
    }

    // ------------------------------------------------------------------
    // Public DTOs and results
    // ------------------------------------------------------------------

    public record ExportBundle(
            String exportFormat,
            int formatVersion,
            String exportedAt,
            String productVersion,
            int sourceSchemaVersion,
            ExportInvestigation investigation,
            List<ExportPollAttempt> pollAttempts,
            List<ExportObservation> observations,
            List<ExportTimelineEntry> timelineEntries,
            ExportManifest manifest) { }

    public record ExportInvestigation(
            String investigationId,
            String captureId,
            Integer requestedObservationCount,
            String clusterId,
            String status,
            String createdAt,
            String startedAt,
            String completedAt,
            int schemaVersion,
            String productVersion) { }

    public record ExportPollAttempt(
            String captureId,
            int attemptIndex,
            String startedAt,
            String completedAt,
            String payloadJson,
            String payloadSha256) { }

    public record ExportObservation(
            String investigationId,
            int observationIndex,
            String observedAt,
            String payloadJson,
            String payloadSha256) { }

    public record ExportTimelineEntry(
            String investigationId,
            long sequence,
            int observationIndex,
            String entryType,
            String observedAt,
            String occurredAt,
            String orderingConfidence,
            String payloadJson,
            String payloadSha256) { }

    public record ExportManifest(String algorithm, int recordCount, String sha256) { }

    public record ExportVerification(
            Path path,
            boolean encrypted,
            String investigationId,
            String captureId,
            int pollAttemptCount,
            int observationCount,
            int timelineEntryCount,
            String manifestSha256,
            long bytes) { }

    public record DeletionResult(
            UUID investigationId,
            int observationCount,
            int timelineEntryCount,
            int pollAttemptCount,
            boolean pollLedgerDeleted) { }

    public record CleanupResult(Instant cutoff, List<UUID> deletedInvestigationIds) {
        public CleanupResult {
            deletedInvestigationIds = List.copyOf(deletedInvestigationIds);
        }
    }

    private record DownloadedExport(ExportBundle bundle, boolean encrypted, long bytesLength) { }
}
