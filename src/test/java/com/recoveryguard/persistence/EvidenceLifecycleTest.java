package com.recoveryguard.persistence;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationSourceResult;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineReconstructor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class EvidenceLifecycleTest {
    @TempDir
    Path tempDir;

    private static final Instant T0 = Instant.parse("2027-01-01T10:00:00Z");
    private static final Instant T1 = T0.plusSeconds(10);

    private Fixture fixture(Path database) {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test");
        store.initialize();
        UUID captureId = UUID.randomUUID();
        UUID investigationId = store.createInvestigation(captureId, 2, "cluster-1", T0);
        ObservationPollAttempt attempt = new ObservationPollAttempt(0, T0, T0.plusSeconds(1),
                ObservationPollAttempt.Status.COMPLETE, T0,
                List.of(new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE,
                        "cluster-1", null, T0, T0.plusMillis(10))),
                "observation:0", null);
        store.appendPollAttempt(captureId, attempt);
        ClusterMetadataSnapshot first = snapshot(T0, 1);
        ClusterMetadataSnapshot second = snapshot(T1, 2);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor()
                .reconstruct(List.of(first, second));
        store.persistTimeline(investigationId, timeline);
        store.completeInvestigation(investigationId, T1);
        return new Fixture(store, captureId, investigationId, timeline, List.of(first, second));
    }

    @Test
    void exportsVerifiesAndImportsCompleteEvidenceWithManifest() {
        Fixture fixture = fixture(tempDir.resolve("source.db"));
        EvidenceLifecycleService service = new EvidenceLifecycleService(fixture.store());
        Path export = tempDir.resolve("out").resolve("investigation.json");

        EvidenceLifecycleService.ExportVerification verification =
                service.exportInvestigation(fixture.investigationId(), export);

        assertFalse(verification.encrypted());
        assertEquals(2, verification.observationCount());
        assertEquals(1, verification.pollAttemptCount());
        assertTrue(verification.timelineEntryCount() >= 2);
        assertEquals(64, verification.manifestSha256().length());
        assertEquals(verification, service.verifyExport(export));

        Path targetDatabase = tempDir.resolve("imported.db");
        UUID imported = service.importExport(export, targetDatabase, "test", null);
        assertEquals(fixture.investigationId(), imported);
        SQLiteEvidenceStore target = new SQLiteEvidenceStore(targetDatabase, "test");
        target.initialize();
        assertEquals(fixture.observations(), target.loadObservations(imported));
        assertEquals(fixture.timeline(), target.loadTimeline(imported));
        assertEquals(InvestigationStatus.COMPLETED, target.findInvestigation(imported).status());
        assertEquals(1, target.loadPollAttempts(fixture.captureId()).size());
        assertTrue(target.listAuditEvents().stream().anyMatch(event ->
                event.action() == AuditEvent.AuditAction.IMPORT
                        && event.resourceId().equals(imported.toString())));
        assertThrows(PersistenceException.class,
                () -> service.importExport(export, targetDatabase, "test", null));
    }

    @Test
    void encryptedExportRequiresKeyAndDetectsTampering() throws Exception {
        Fixture fixture = fixture(tempDir.resolve("encrypted-source.db"));
        EvidenceLifecycleService service = new EvidenceLifecycleService(fixture.store());
        Path export = tempDir.resolve("encrypted.rgx");
        char[] key = "correct-horse-battery".toCharArray();
        char[] wrong = "incorrect-horse-battery".toCharArray();

        EvidenceLifecycleService.ExportVerification verification =
                service.exportInvestigationEncrypted(fixture.investigationId(), export, key);
        assertTrue(verification.encrypted());
        assertThrows(PersistenceException.class, () -> service.verifyExport(export));
        assertThrows(PersistenceException.class, () -> service.verifyExport(export, wrong));
        assertTrue(service.verifyExport(export, key).encrypted());
        assertFalse(new String(Files.readAllBytes(export), StandardCharsets.ISO_8859_1)
                .contains("cluster-1"));

        Path importedDatabase = tempDir.resolve("encrypted-import.db");
        UUID imported = service.importExport(export, importedDatabase, "test", key);
        assertEquals(fixture.investigationId(), imported);

        byte[] tampered = Files.readAllBytes(export);
        tampered[tampered.length - 2] ^= 0x01;
        Files.write(export, tampered);
        assertThrows(PersistenceException.class, () -> service.verifyExport(export, key));
    }

    @Test
    void rejectsTamperedManifestTruncatedFileAndUnsupportedFormat() throws Exception {
        Fixture fixture = fixture(tempDir.resolve("tamper-source.db"));
        EvidenceLifecycleService service = new EvidenceLifecycleService(fixture.store());
        Path export = tempDir.resolve("tamper.json");
        service.exportInvestigation(fixture.investigationId(), export);
        String original = Files.readString(export);

        Files.writeString(export, original.replace("cluster-1", "cluster-x"));
        assertThrows(PersistenceException.class, () -> service.verifyExport(export));

        Files.writeString(export, original.replace("\"formatVersion\":1", "\"formatVersion\":99"));
        assertThrows(PersistenceException.class, () -> service.verifyExport(export));

        Files.writeString(export, original.substring(0, original.length() / 2));
        assertThrows(PersistenceException.class, () -> service.verifyExport(export));

        Files.writeString(export, "not-json");
        assertThrows(PersistenceException.class, () -> service.verifyExport(export));
    }

    @Test
    void detectsCorruptedStoredEvidenceBeforeExport() throws Exception {
        Fixture fixture = fixture(tempDir.resolve("corrupt-store.db"));
        EvidenceLifecycleService service = new EvidenceLifecycleService(fixture.store());
        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + fixture.store().databasePath());
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER observations_no_update");
            statement.execute("UPDATE observations SET payload_json = '{}' "
                    + "WHERE investigation_id = '" + fixture.investigationId() + "'");
        }
        assertThrows(PersistenceException.class,
                () -> service.exportInvestigation(fixture.investigationId(),
                        tempDir.resolve("should-not-exist.json")));
        assertFalse(Files.exists(tempDir.resolve("should-not-exist.json")));
    }

    @Test
    void deletionIsControlledAuditedAndRetainsAuditHistoryAndTriggers() throws Exception {
        Fixture fixture = fixture(tempDir.resolve("delete.db"));
        SQLiteEvidenceStore store = fixture.store();
        store.appendAuditEvent("operator", AuditEvent.AuditAction.ACCESS, "investigation",
                fixture.investigationId().toString(), AuditEvent.AuditOutcome.SUCCESS,
                "viewed");
        EvidenceLifecycleService service = new EvidenceLifecycleService(store);

        UUID active = store.createInvestigation("cluster-1", T0);
        assertThrows(PersistenceException.class,
                () -> service.deleteInvestigation(active, "admin"));

        EvidenceLifecycleService.DeletionResult result =
                service.deleteInvestigation(fixture.investigationId(), "admin");
        assertEquals(2, result.observationCount());
        assertTrue(result.timelineEntryCount() >= 2);
        assertEquals(1, result.pollAttemptCount());
        assertTrue(result.pollLedgerDeleted());
        assertThrows(PersistenceException.class,
                () -> store.findInvestigation(fixture.investigationId()));
        List<AuditEvent> audit = store.listAuditEvents();
        assertTrue(audit.stream().anyMatch(event -> event.action() == AuditEvent.AuditAction.ACCESS));
        assertTrue(audit.stream().anyMatch(event -> event.action() == AuditEvent.AuditAction.DELETE
                && event.resourceId().equals(fixture.investigationId().toString())));

        store.appendObservation(active, 0, snapshot(T0, 1));
        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            assertThrows(java.sql.SQLException.class, () -> statement.execute(
                    "DELETE FROM observations WHERE investigation_id = '" + active + "'"));
        }
    }

    @Test
    void cleanupHonoursAgeRetainedCountActiveStateAndLegalHold() {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("cleanup.db"), "test");
        store.initialize();
        EvidenceLifecycleService service = new EvidenceLifecycleService(store);

        UUID oldCompleted = completedInvestigation(store, T0.minus(Duration.ofDays(30)),
                T0.minus(Duration.ofDays(29)));
        UUID oldHeld = completedInvestigation(store, T0.minus(Duration.ofDays(25)),
                T0.minus(Duration.ofDays(24)));
        UUID oldActive = store.createInvestigation("cluster-1", T0.minus(Duration.ofDays(40)));
        UUID recent = completedInvestigation(store, T0.minus(Duration.ofDays(1)), T0);

        EvidenceLifecycleService.CleanupResult first = service.cleanup(
                T0, Duration.ofDays(7), 10, Set.of(oldHeld), "admin");
        assertEquals(List.of(oldCompleted), first.deletedInvestigationIds());
        assertThrows(PersistenceException.class, () -> store.findInvestigation(oldCompleted));
        assertEquals(InvestigationStatus.COMPLETED, store.findInvestigation(oldHeld).status());
        assertEquals(InvestigationStatus.IN_PROGRESS, store.findInvestigation(oldActive).status());
        assertEquals(InvestigationStatus.COMPLETED, store.findInvestigation(recent).status());

        EvidenceLifecycleService.CleanupResult capped = service.cleanup(
                T0, Duration.ofDays(365), 1, Set.of(oldHeld, oldActive), "admin");
        assertEquals(List.of(recent), capped.deletedInvestigationIds());
        // Held and active investigations remain even when the retained count
        // exceeds the cap; the cap deletes only eligible records.
        assertEquals(2, service.listInvestigations().size());
        assertEquals(InvestigationStatus.COMPLETED, store.findInvestigation(oldHeld).status());
        assertEquals(InvestigationStatus.IN_PROGRESS, store.findInvestigation(oldActive).status());
    }

    @Test
    void backupWhileActiveRestoresConsistentSnapshotAndRejectsCorruptBackup() throws Exception {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("live.db"), "test");
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", T0);
        store.appendObservation(investigationId, 0, snapshot(T0, 1));
        EvidenceLifecycleService service = new EvidenceLifecycleService(store);

        Path backup = tempDir.resolve("backup").resolve("live-backup.db");
        service.backup(backup, "operator");
        assertTrue(Files.isRegularFile(backup));
        assertTrue(store.listAuditEvents().stream().anyMatch(event ->
                event.action() == AuditEvent.AuditAction.BACKUP));

        store.appendObservation(investigationId, 1, snapshot(T1, 2));
        assertEquals(2, store.loadObservations(investigationId).size());

        Path restoredPath = tempDir.resolve("restored").resolve("restored.db");
        service.restore(backup, restoredPath, "operator", "test");
        SQLiteEvidenceStore restored = new SQLiteEvidenceStore(restoredPath, "test");
        assertEquals(1, restored.loadObservations(investigationId).size());
        restored.verifyIntegrity(investigationId);
        assertTrue(restored.listAuditEvents().stream().anyMatch(event ->
                event.action() == AuditEvent.AuditAction.RESTORE));

        Path corrupt = tempDir.resolve("corrupt-backup.db");
        Files.writeString(corrupt, "not a valid database");
        assertThrows(PersistenceException.class,
                () -> service.restore(corrupt, restoredPath, "operator", "test"));
        assertEquals(1, restored.loadObservations(investigationId).size());
    }

    @Test
    void auditEventsAreAppendOnlyAndRedactSecrets() throws Exception {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("audit.db"), "test");
        store.initialize();
        store.appendAuditEvent("admin", AuditEvent.AuditAction.CONFIG_CHANGE, "config", "client",
                AuditEvent.AuditOutcome.SUCCESS,
                "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule "
                        + "required username=\"observer\" password=\"secret-value-123\"; "
                        + "ssl.keystore.password=hunter2-secret");
        List<AuditEvent> events = store.listAuditEvents();
        assertEquals(1, events.size());
        String detail = events.get(0).detail();
        assertFalse(detail.contains("secret-value-123"));
        assertFalse(detail.contains("hunter2-secret"));
        assertTrue(detail.contains("<redacted>"));
        try (Connection connection = DriverManager.getConnection(
                "jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            assertThrows(java.sql.SQLException.class, () -> statement.execute(
                    "UPDATE audit_events SET detail = 'tampered'"));
            assertThrows(java.sql.SQLException.class, () -> statement.execute(
                    "DELETE FROM audit_events"));
        }
    }

    private static UUID completedInvestigation(SQLiteEvidenceStore store, Instant startedAt,
                                               Instant completedAt) {
        UUID id = store.createInvestigation("cluster-1", startedAt);
        store.appendObservation(id, 0, snapshot(startedAt, 1));
        ClusterMetadataSnapshot first = snapshot(startedAt, 1);
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor().reconstruct(List.of(first));
        store.persistTimeline(id, timeline);
        store.completeInvestigation(id, completedAt);
        return id;
    }

    private static ClusterMetadataSnapshot snapshot(Instant at, int leader) {
        PartitionMetadataSnapshot partition = new PartitionMetadataSnapshot(
                leader, Set.of(1, 2), Set.of(1, 2));
        return new ClusterMetadataSnapshot("cluster-1", at, Set.of(1, 2),
                Map.of(new PartitionRef("orders", 0), partition),
                Map.of(1, "rack-a", 2, "rack-b"),
                FeatureMetadataEvidence.unavailable(at, "not requested"),
                MetadataQuorumEvidence.unavailable(at, "not requested"));
    }

    private record Fixture(SQLiteEvidenceStore store, UUID captureId, UUID investigationId,
                           RecoveryTimeline timeline, List<ClusterMetadataSnapshot> observations) { }
}
