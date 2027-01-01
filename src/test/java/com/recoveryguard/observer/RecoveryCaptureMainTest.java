package com.recoveryguard.observer;

import com.recoveryguard.persistence.SQLiteEvidenceStore;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.ObservationSourceResult;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineReconstructor;
import com.recoveryguard.persistence.InvestigationStatus;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Instant;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.List;
import com.recoveryguard.evidence.ObservationPollAttempt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryCaptureMainTest {
    @TempDir
    Path tempDir;

    @Test
    void helpPrintsUsageWithoutConnectingToKafka() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        int exitCode = RecoveryCaptureMain.run(
                new String[]{"--help"},
                new PrintStream(output),
                new PrintStream(error));

        assertEquals(0, exitCode);
        assertTrue(output.toString().contains("RecoveryCaptureMain"));
        assertEquals("", error.toString());
    }

    @Test
    void rejectsMissingBootstrapServer() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        int exitCode = RecoveryCaptureMain.run(
                new String[]{"--database", tempDir.resolve("test.db").toString()},
                new PrintStream(output),
                new PrintStream(error));

        assertEquals(30, exitCode);
        assertTrue(error.toString().contains("--bootstrap-server is required"));
    }

    @Test
    void rejectsOverallDeadlineShorterThanRequestTimeout() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        int exitCode = RecoveryCaptureMain.run(
                new String[]{
                        "--bootstrap-server", "localhost:29092",
                        "--timeout-ms", "10000",
                        "--deadline-ms", "5000"
                },
                new PrintStream(output),
                new PrintStream(error));

        assertEquals(30, exitCode);
        assertTrue(error.toString().contains("--deadline-ms must be between --timeout-ms and 3600000"));
    }

    @Test
    void recordsEveryRemainingPollAsSkippedAfterDeadlineWithoutCreatingAdminClients() {
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("deadline.db"), "test-version");
        store.initialize();
        UUID captureId = UUID.randomUUID();

        int lastIndex = RecoveryCaptureMain.appendDeadlineSkippedPolls(store, captureId, 2, 5);

        assertEquals(4, lastIndex);
        List<ObservationPollAttempt> attempts = store.loadPollAttempts(captureId);
        assertEquals(3, attempts.size());
        assertEquals(List.of(2, 3, 4), attempts.stream()
                .map(ObservationPollAttempt::attemptIndex).toList());
        assertTrue(attempts.stream().allMatch(attempt ->
                attempt.status() == ObservationPollAttempt.Status.FAILED
                        && attempt.sources().size() == 1
                        && attempt.sources().get(0).source().equals("poll-scheduler")
                        && attempt.error().contains("deadline expired")));
    }

    @Test
    void rejectsObservationCountOutsideSupportedRange() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        int exitCode = RecoveryCaptureMain.run(
                new String[]{
                        "--bootstrap-server", "localhost:29092",
                        "--observations", "1"
                },
                new PrintStream(output),
                new PrintStream(error));

        assertEquals(30, exitCode);
        assertTrue(error.toString().contains("--observations must be between 2 and 200"));
    }

    @Test
    void evaluatesStoredInvestigationAndWritesRealReportWithConfiguredGapLimits() throws Exception {
        Path database = tempDir.resolve("stored-evidence.db");
        Path report = tempDir.resolve("stored-report.json");
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test-version");
        store.initialize();

        Instant firstAt = Instant.now().minusSeconds(30);
        Instant secondAt = firstAt.plusSeconds(10);
        PartitionRef partition = new PartitionRef("orders", 0);
        ClusterMetadataSnapshot first = new ClusterMetadataSnapshot(
                "cluster-stored", firstAt, Set.of(1, 2),
                Map.of(partition, new PartitionMetadataSnapshot(1, Set.of(1, 2), Set.of(1, 2))));
        ClusterMetadataSnapshot second = new ClusterMetadataSnapshot(
                "cluster-stored", secondAt, Set.of(1, 2),
                Map.of(partition, new PartitionMetadataSnapshot(1, Set.of(1, 2), Set.of(1, 2))));
        UUID investigationId = store.createInvestigation("cluster-stored", firstAt);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor().reconstruct(List.of(first, second));
        store.persistTimeline(investigationId, timeline);
        UUID captureId = UUID.randomUUID();
        store.appendPollAttempt(captureId, completeAttempt(0, firstAt));
        store.appendPollAttempt(captureId, completeAttempt(1, secondAt));
        store.verifyIntegrity(investigationId);
        store.completeInvestigation(investigationId, secondAt.plusSeconds(1));

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int exitCode = RecoveryCaptureMain.run(new String[]{
                "--database", database.toString(),
                "--evaluate-investigation", investigationId.toString(),
                "--capture-id", captureId.toString(),
                "--interval-ms", "100",
                "--max-sample-age-ms", "1000",
                "--report", report.toString()
        }, new PrintStream(output), new PrintStream(error));

        assertEquals(20, exitCode);
        assertTrue(java.nio.file.Files.isRegularFile(report));
        String json = java.nio.file.Files.readString(report);
        ReportSchemaValidator.validate(json);
        assertTrue(json.contains("\"observationGapFindings\""));
        assertTrue(json.contains("MISSING_POLL"));
        assertTrue(json.contains("STALE_SAMPLE"));
        assertTrue(output.toString().contains("Final report written"));
        assertTrue(error.toString().contains("Recovery verdict:"));
        assertEquals(InvestigationStatus.COMPLETED, store.findInvestigation(investigationId).status());
    }

    @Test
    void returnsInvalidInputForUnknownStoredInvestigation() {
        Path database = tempDir.resolve("missing.db");
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test-version");
        store.initialize();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        int exitCode = RecoveryCaptureMain.run(new String[]{
                "--database", database.toString(),
                "--evaluate-investigation", UUID.randomUUID().toString(),
                "--capture-id", UUID.randomUUID().toString()
        }, new PrintStream(output), new PrintStream(error));

        assertEquals(30, exitCode);
        assertTrue(error.toString().contains("Investigation was not found"));
    }

    private static ObservationPollAttempt completeAttempt(int index, Instant startedAt) {
        Instant completedAt = startedAt.plusMillis(10);
        return new ObservationPollAttempt(index, startedAt, completedAt,
                ObservationPollAttempt.Status.COMPLETE, startedAt.plusMillis(5),
                List.of(new ObservationSourceResult("cluster",
                        ObservationSourceResult.Status.COMPLETE, "cluster:" + index, null)),
                "observation:" + index, null);
    }


    @Test
    void returnsInvalidInputForDamagedStoredEvidenceHash() throws Exception {
        Path database = tempDir.resolve("damaged-evidence.db");
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test-version");
        store.initialize();
        Instant firstAt = Instant.now().minusSeconds(5);
        Instant secondAt = firstAt.plusSeconds(1);
        ClusterMetadataSnapshot first = new ClusterMetadataSnapshot(
                "cluster-damaged", firstAt, Set.of(1, 2), Map.of());
        ClusterMetadataSnapshot second = new ClusterMetadataSnapshot(
                "cluster-damaged", secondAt, Set.of(1, 2), Map.of());
        UUID investigationId = store.createInvestigation("cluster-damaged", firstAt);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor().reconstruct(List.of(first, second));
        store.persistTimeline(investigationId, timeline);
        UUID captureId = UUID.randomUUID();
        store.appendPollAttempt(captureId, completeAttempt(0, firstAt));
        store.appendPollAttempt(captureId, completeAttempt(1, secondAt));
        store.verifyIntegrity(investigationId);
        store.completeInvestigation(investigationId, secondAt.plusSeconds(1));

        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + store.databasePath());
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER observations_no_update");
            statement.execute("UPDATE observations SET payload_sha256 = '" + "0".repeat(64)
                    + "' WHERE investigation_id = '" + investigationId + "' AND observation_index = 0");
        }

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int exitCode = RecoveryCaptureMain.run(new String[]{
                "--database", database.toString(),
                "--evaluate-investigation", investigationId.toString(),
                "--capture-id", captureId.toString()
        }, new PrintStream(output), new PrintStream(error));

        assertEquals(30, exitCode);
        assertTrue(error.toString().contains("Evidence integrity check failed in observations"));
    }


    @Test
    void writesStructuredOperationalTelemetrySeparatelyFromReportSchema() throws Exception {
        Path database = tempDir.resolve("telemetry.db");
        Path report = tempDir.resolve("telemetry-report.json");
        Path metrics = tempDir.resolve("telemetry/operational-metrics.json");
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "test-version");
        store.initialize();
        Instant firstAt = Instant.now().minusSeconds(10);
        Instant secondAt = firstAt.plusSeconds(2);
        ClusterMetadataSnapshot first = new ClusterMetadataSnapshot(
                "cluster-telemetry", firstAt, Set.of(1, 2), Map.of());
        ClusterMetadataSnapshot second = new ClusterMetadataSnapshot(
                "cluster-telemetry", secondAt, Set.of(1, 2), Map.of());
        UUID investigationId = store.createInvestigation("cluster-telemetry", firstAt);
        store.appendObservation(investigationId, 0, first);
        store.appendObservation(investigationId, 1, second);
        store.persistTimeline(investigationId,
                new RecoveryTimelineReconstructor().reconstruct(List.of(first, second)));
        UUID captureId = UUID.randomUUID();
        store.appendPollAttempt(captureId, completeAttempt(0, firstAt));
        store.appendPollAttempt(captureId, new ObservationPollAttempt(1, secondAt,
                secondAt.plusMillis(20), ObservationPollAttempt.Status.FAILED, null,
                List.of(new ObservationSourceResult("ledger-source",
                        ObservationSourceResult.Status.FAILED, null, "simulated source failure")),
                null, "simulated source failure"));
        store.completeInvestigation(investigationId, secondAt.plusSeconds(1));

        int exitCode = RecoveryCaptureMain.run(new String[]{
                "--database", database.toString(),
                "--evaluate-investigation", investigationId.toString(),
                "--capture-id", captureId.toString(),
                "--report", report.toString(),
                "--metrics", metrics.toString(),
                "--interval-ms", "1000",
                "--max-sample-age-ms", "60000"
        }, new PrintStream(new ByteArrayOutputStream()), new PrintStream(new ByteArrayOutputStream()));

        assertTrue(java.nio.file.Files.isRegularFile(metrics));
        String json = java.nio.file.Files.readString(metrics);
        assertTrue(json.contains("\"schemaVersion\" : 1"));
        assertTrue(json.contains("\"pollAttemptCount\" : 2"));
        assertTrue(json.contains("\"FAILED\" : 1"));
        assertTrue(json.contains("\"nonCompleteSources\""));
        assertTrue(json.contains("ledger-source"));
        assertTrue(json.contains("\"observerHealth\" : \"DEGRADED\""));
        assertTrue(json.contains("\"kafkaHealth\" : \"NOT_ASSESSED\""));
        assertTrue(json.contains("\"gaps\""));
        assertTrue(json.contains("\"storage\""));
        assertTrue(json.contains("\"verdict\""));
        assertTrue(json.contains("\"recoveryVerdict\""));
        ReportSchemaValidator.validate(java.nio.file.Files.readString(report));
        assertEquals(20, exitCode);
    }

}
