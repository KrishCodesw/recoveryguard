package com.recoveryguard.observer;

import com.recoveryguard.persistence.SQLiteEvidenceStore;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Instant;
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

        assertEquals(2, exitCode);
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

        assertEquals(2, exitCode);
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

        assertEquals(2, exitCode);
        assertTrue(error.toString().contains("--observations must be between 2 and 200"));
    }
}
