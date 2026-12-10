package com.recoveryguard.observer;

import com.recoveryguard.engine.RecordIntegrityEvidence;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RecordEvidenceScopeValidationTest {
    private static final String HASH = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    private static ClusterMetadataSnapshot snapshot() {
        return new ClusterMetadataSnapshot("cluster-a", Instant.parse("2026-12-09T10:00:00Z"),
                Set.of(1), Map.of(new PartitionRef("orders", 0),
                new PartitionMetadataSnapshot(1, Set.of(1), Set.of(1))));
    }

    private static RecordIntegrityEvidence evidence(String cluster, String run, String topic) {
        List<RecordIntegrityEvidence.ProducerRecordOutcome> outcomes = topic == null ? List.of()
                : List.of(new RecordIntegrityEvidence.ProducerRecordOutcome(
                        "record-1", HASH, RecordIntegrityEvidence.ProducerOutcome.ACKNOWLEDGED,
                        topic, 0, 1L));
        return new RecordIntegrityEvidence(1, cluster, run,
                new RecordIntegrityEvidence.ProducerAcknowledgementSource("producer", true, outcomes),
                new RecordIntegrityEvidence.PostRecoveryReadbackSource("readback", true, List.of()));
    }

    @Test
    void acceptsMatchingRunClusterAndTopicScope() {
        assertDoesNotThrow(() -> RecoveryCaptureMain.validateRecordEvidence(
                evidence("cluster-a", "lab-run-1", "orders"), "lab-run-1", "cluster-a",
                List.of(snapshot())));
    }

    @Test
    void rejectsMismatchedRunId() {
        assertThrows(IllegalArgumentException.class, () -> RecoveryCaptureMain.validateRecordEvidence(
                evidence("cluster-a", "lab-run-2", "orders"), "lab-run-1", "cluster-a",
                List.of(snapshot())));
    }

    @Test
    void rejectsMismatchedClusterId() {
        assertThrows(IllegalArgumentException.class, () -> RecoveryCaptureMain.validateRecordEvidence(
                evidence("cluster-b", "lab-run-1", "orders"), "lab-run-1", "cluster-a",
                List.of(snapshot())));
    }

    @Test
    void rejectsTopicOutsideMetadataScope() {
        assertThrows(IllegalArgumentException.class, () -> RecoveryCaptureMain.validateRecordEvidence(
                evidence("cluster-a", "lab-run-1", "payments"), "lab-run-1", "cluster-a",
                List.of(snapshot())));
    }
}
