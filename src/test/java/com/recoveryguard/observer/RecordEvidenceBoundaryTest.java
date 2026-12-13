package com.recoveryguard.observer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.recoveryguard.engine.RecordIntegrityEvidence;
import com.recoveryguard.engine.RecordIntegrityEvidence.PostRecoveryReadbackSource;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerAcknowledgementSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;

class RecordEvidenceBoundaryTest {

    @TempDir
    Path tempDir;

    @Test
    void rejectsMalformedEvidenceJson() throws Exception {
        Path path = tempDir.resolve("malformed.json");
        Files.writeString(path, "{ \"schemaVersion\": 1, \"clusterId\": ");

        assertThrows(IOException.class,
                () -> new com.recoveryguard.engine.JsonRecordIntegrityEvidenceSource().load(path));
    }

    @Test
    void rejectsStaleEvidenceFromAnotherRun() {
        RecordIntegrityEvidence evidence = evidence();

        assertThrows(IllegalArgumentException.class,
                () -> RecoveryCaptureMain.validateRecordEvidence(
                        evidence, "current-run", "cluster-1", List.of()));
    }

    @Test
    void rejectsEvidenceFromAnotherCluster() {
        RecordIntegrityEvidence evidence = evidence();

        assertThrows(IllegalArgumentException.class,
                () -> RecoveryCaptureMain.validateRecordEvidence(
                        evidence, "run-1", "different-cluster", List.of()));
    }

    @Test
    void rejectsProducerAndReadbackIdentityMismatch() {
        RecordIntegrityEvidence evidence = new RecordIntegrityEvidence(
                1, "cluster-1", "run-1",
                new ProducerAcknowledgementSource("same-source", true, List.of()),
                new PostRecoveryReadbackSource("same-source", true, List.of()));

        assertThrows(IllegalArgumentException.class,
                () -> RecoveryCaptureMain.validateRecordEvidence(
                        evidence, "run-1", "cluster-1", List.of()));
    }

    private static RecordIntegrityEvidence evidence() {
        return new RecordIntegrityEvidence(
                1, "cluster-1", "run-1",
                new ProducerAcknowledgementSource("producer", true, List.of()),
                new PostRecoveryReadbackSource("readback", true, List.of()));
    }
}
