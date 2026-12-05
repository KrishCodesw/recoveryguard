package com.recoveryguard.engine;

import com.recoveryguard.engine.RecordIntegrityEvidence.ObservedRecord;
import com.recoveryguard.engine.RecordIntegrityEvidence.PostRecoveryReadbackSource;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerAcknowledgementSource;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerOutcome;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerRecordOutcome;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecordIntegrityEvidenceEvaluatorTest {

    private static final String CLUSTER_ID = "cluster-1";
    private static final String RUN_ID = "run-004";
    private static final String RECORD_ID = "record-001";
    private static final String HASH = "a".repeat(64);
    private static final String OTHER_HASH = "b".repeat(64);
    private static final String BUNDLE_HASH = "c".repeat(64);

    private final RecordIntegrityEvidenceEvaluator evaluator =
            new RecordIntegrityEvidenceEvaluator();

    @Test
    void completeIndependentEvidenceValidatesAcknowledgedRecords() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of(observed(RECORD_ID, HASH, 0, 11L))),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED, verdict);
    }

    @Test
    void missingAcknowledgedRecordProvesDataIntegrityFailure() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of()),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE, verdict);
    }

    @Test
    void payloadMismatchProvesDataIntegrityFailure() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of(observed(RECORD_ID, OTHER_HASH, 0, 11L))),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE, verdict);
    }

    @Test
    void locationMismatchProvesDataIntegrityFailure() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of(observed(RECORD_ID, HASH, 0, 12L))),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE, verdict);
    }

    @Test
    void incompleteReadbackCannotProveLoss() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, false,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of()),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.INCONCLUSIVE, verdict);
    }

    @Test
    void unknownProducerOutcomeCannotProveAcknowledgedWriteLoss() {
        String unknownId = "record-unknown";
        RecordIntegrityEvidence evidence = evidence(true, true,
                List.of(unknown(unknownId)),
                List.of());

        CheckResult check = evaluateCheck(evidence, CLUSTER_ID);

        assertEquals(Outcome.INCONCLUSIVE, check.outcome());
        assertTrue(check.evidenceRefs().contains("record:" + unknownId));
        assertTrue(check.limitations().stream()
                .anyMatch(value -> value.contains("Unknown producer outcomes")));
        assertEquals(DataIntegrityVerdict.INCONCLUSIVE,
                verdictFor(evidence, CLUSTER_ID));
    }

    @Test
    void unknownProducerOutcomeFoundInReadbackRemainsInconclusive() {
        String unknownId = "record-unknown";
        RecordIntegrityEvidence evidence = evidence(true, true,
                List.of(unknown(unknownId)),
                List.of(observed(unknownId, HASH, 0, 12L)));

        CheckResult check = evaluateCheck(evidence, CLUSTER_ID);

        assertEquals(Outcome.INCONCLUSIVE, check.outcome());
        assertTrue(check.evidenceRefs().contains("record:" + unknownId));
        assertTrue(check.limitations().stream()
                .anyMatch(value -> value.contains("Unknown producer outcomes")));
        assertEquals(DataIntegrityVerdict.INCONCLUSIVE,
                verdictFor(evidence, CLUSTER_ID));
    }

    @Test
    void preservedAcknowledgementsDoNotHideAnotherUnknownOutcome() {
        String unknownId = "record-unknown";
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(
                                ack(RECORD_ID, HASH, 0, 11L),
                                unknown(unknownId)),
                        List.of(observed(RECORD_ID, HASH, 0, 11L))),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.INCONCLUSIVE, verdict);
    }

    @Test
    void confirmedMissingWriteStillProvesFailureWhenAnotherOutcomeIsUnknown() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(
                                ack(RECORD_ID, HASH, 0, 11L),
                                unknown("record-unknown")),
                        List.of()),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE, verdict);
    }

    @Test
    void rejectedSendFoundInReadbackProvesContradiction() {
        RecordIntegrityEvidence evidence = evidence(true, true,
                List.of(new ProducerRecordOutcome(
                        RECORD_ID, HASH, ProducerOutcome.NOT_ACKNOWLEDGED, null, null, null)),
                List.of(observed(RECORD_ID, HASH, 0, 11L)));

        DataIntegrityVerdict verdict = evaluate(evidence, CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE, verdict);
    }

    @Test
    void rejectedSendMissingFromReadbackRemainsInconclusive() {
        RecordIntegrityEvidence evidence = evidence(true, true,
                List.of(new ProducerRecordOutcome(
                        RECORD_ID, HASH, ProducerOutcome.NOT_ACKNOWLEDGED, null, null, null)),
                List.of());

        DataIntegrityVerdict verdict = evaluate(evidence, CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.INCONCLUSIVE, verdict);
    }

    @Test
    void duplicateRecordIdInCompleteReadbackProvesContractViolation() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of(
                                observed(RECORD_ID, HASH, 0, 11L),
                                observed(RECORD_ID, HASH, 0, 12L))),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE, verdict);
    }

    @Test
    void clusterMismatchCannotValidateOrFailRecordIntegrity() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(ack(RECORD_ID, HASH, 0, 11L)),
                        List.of(observed(RECORD_ID, HASH, 0, 11L))),
                "different-cluster");

        assertEquals(DataIntegrityVerdict.INCONCLUSIVE, verdict);
    }

    @Test
    void zeroConfirmedAcknowledgementsCannotValidateRecordIntegrity() {
        DataIntegrityVerdict verdict = evaluate(
                evidence(true, true,
                        List.of(unknown("record-unknown")),
                        List.of()),
                CLUSTER_ID);

        assertEquals(DataIntegrityVerdict.INCONCLUSIVE, verdict);
    }

    @Test
    void metadataOnlyEvidenceLeavesRecordIntegrityNotAssessed() {
        VerdictResult result = VerdictEngine.decide(List.of(
                new CheckResult(
                        "metadata-recovery",
                        Kind.RECOVERY_PROOF,
                        true,
                        Outcome.PASS,
                        List.of("snapshot:final"),
                        List.of())));

        assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
    }

    private DataIntegrityVerdict evaluate(RecordIntegrityEvidence evidence, String expectedClusterId) {
        return verdictFor(evidence, expectedClusterId);
    }

    private DataIntegrityVerdict verdictFor(
            RecordIntegrityEvidence evidence, String expectedClusterId) {
        CheckResult check = evaluateCheck(evidence, expectedClusterId);
        return VerdictEngine.decide(List.of(
                new CheckResult(
                        "metadata-recovery",
                        Kind.RECOVERY_PROOF,
                        true,
                        Outcome.PASS,
                        List.of("snapshot:final"),
                        List.of()),
                check)).dataIntegrityVerdict();
    }

    private CheckResult evaluateCheck(RecordIntegrityEvidence evidence, String expectedClusterId) {
        return evaluator.evaluate(
                expectedClusterId,
                new LoadedRecordIntegrityEvidence(evidence, BUNDLE_HASH));
    }

    private static RecordIntegrityEvidence evidence(
            boolean producerComplete,
            boolean readbackComplete,
            List<ProducerRecordOutcome> outcomes,
            List<ObservedRecord> records) {
        return new RecordIntegrityEvidence(
                1,
                CLUSTER_ID,
                RUN_ID,
                new ProducerAcknowledgementSource("producer-ledger", producerComplete, outcomes),
                new PostRecoveryReadbackSource("readback-scan", readbackComplete, records));
    }

    private static ProducerRecordOutcome ack(
            String id, String hash, int partition, long offset) {
        return new ProducerRecordOutcome(
                id, hash, ProducerOutcome.ACKNOWLEDGED, "orders", partition, offset);
    }

    private static ProducerRecordOutcome unknown(String id) {
        return new ProducerRecordOutcome(
                id, HASH, ProducerOutcome.UNKNOWN, null, null, null);
    }

    private static ObservedRecord observed(String id, String hash, int partition, long offset) {
        return new ObservedRecord(id, hash, "orders", partition, offset);
    }
}
