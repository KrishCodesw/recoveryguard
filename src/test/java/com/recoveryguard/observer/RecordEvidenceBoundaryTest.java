package com.recoveryguard.observer;

import com.recoveryguard.engine.RecordIntegrityEvidence;
import com.recoveryguard.engine.RecordIntegrityEvidence.PostRecoveryReadbackSource;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerAcknowledgementSource;
import com.recoveryguard.engine.LoadedRecordIntegrityEvidence;
import com.recoveryguard.engine.RecordIntegrityEvidenceEvaluator;
import com.recoveryguard.engine.Outcome;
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

    @Test
    void partialProducerEvidenceRemainsInconclusive() {
        RecordIntegrityEvidence partial = new RecordIntegrityEvidence(
                1, "cluster-1", "run-1",
                new ProducerAcknowledgementSource("producer", false, List.of()),
                new PostRecoveryReadbackSource("readback", true, List.of()));

        var result = new RecordIntegrityEvidenceEvaluator().evaluate(
                "cluster-1", new LoadedRecordIntegrityEvidence(partial, "a".repeat(64)));

        org.junit.jupiter.api.Assertions.assertEquals(Outcome.INCONCLUSIVE, result.outcome());
    }

    private static RecordIntegrityEvidence evidence() {
        return new RecordIntegrityEvidence(
                1, "cluster-1", "run-1",
                new ProducerAcknowledgementSource("producer", true, List.of()),
                new PostRecoveryReadbackSource("readback", true, List.of()));
    }
}
