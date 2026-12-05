package com.recoveryguard.engine;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VerdictEngineDecisionTableTest {

    @Test
    void requiredErrorTakesPrecedenceAndIncompleteEvidenceRemainsVisible() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("recovery-proof", Kind.RECOVERY_PROOF, true, Outcome.PASS, "recovery:1"),
                check("required-error", Kind.EVIDENCE_GATE, true, Outcome.ERROR),
                check("required-incomplete", Kind.EVIDENCE_GATE, true, Outcome.INCONCLUSIVE)));

        assertEquals(Verdict.VALIDATION_ERROR, result.verdict());
        assertEquals(List.of("required-error"), result.errorCheckIds());
        assertEquals(List.of("required-incomplete"), result.inconclusiveCheckIds());
        assertEquals(Outcome.INCONCLUSIVE, evaluation(result, "required-incomplete").outcome());
    }

    @Test
    void emptyCheckListReturnsInconclusiveAndDoesNotAssessIntegrity() {
        VerdictResult result = VerdictEngine.decide(List.of());

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
        assertEquals(0, result.requiredRecoveryChecksTotal());
        assertEquals(0, result.requiredIntegrityChecksTotal());
    }

    @Test
    void metadataRecoveryCanBeValidatedWithoutIntegrityProof() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("leader-is-valid", Kind.RECOVERY_PROOF, true,
                        Outcome.PASS, "snapshot:final"),
                check("capture-complete", Kind.EVIDENCE_GATE, true,
                        Outcome.PASS, "investigation:1")));

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
        assertEquals(2, result.requiredRecoveryChecksPassed());
        assertEquals(2, result.requiredRecoveryChecksTotal());
    }

    @Test
    void requiredRecoveryTransitionNotObservedHasItsOwnVerdict() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("capture-complete", Kind.EVIDENCE_GATE, true,
                        Outcome.PASS, "investigation:1"),
                check("recovery-transition", Kind.RECOVERY_PROOF, true,
                        Outcome.NOT_OBSERVED, "timeline:cluster:1")));

        assertEquals(Verdict.RECOVERY_NOT_OBSERVED, result.verdict());
        assertEquals(List.of("recovery-transition"), result.notObservedCheckIds());
        assertEquals(List.of(), result.inconclusiveCheckIds());
    }

    @Test
    void evidenceGatesAloneCannotValidateRecovery() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("capture-complete", Kind.EVIDENCE_GATE, true, Outcome.PASS),
                check("cluster-identity-stable", Kind.EVIDENCE_GATE, true, Outcome.PASS)));

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
    }

    @Test
    void provenRecoveryFailureUsesItsOwnScope() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("leader-is-valid", Kind.RECOVERY_PROOF, true,
                        Outcome.VIOLATION_PROVEN, "snapshot:final"),
                check("record-check", Kind.INTEGRITY_PROOF, false, Outcome.PASS)));

        assertEquals(Verdict.RECOVERY_FAILURE, result.verdict());
        assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
        assertEquals(List.of("leader-is-valid"), result.provenRecoveryFailureCheckIds());
        assertTrue(result.provenIntegrityViolationCheckIds().isEmpty());
    }

    @Test
    void provenDataIntegrityFailureDoesNotChangeRecoveryScope() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("leader-is-valid", Kind.RECOVERY_PROOF, true,
                        Outcome.PASS, "snapshot:final"),
                check("record-integrity", Kind.INTEGRITY_PROOF, false,
                        Outcome.VIOLATION_PROVEN, "ledger:expected", "ledger:observed")));

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE,
                result.dataIntegrityVerdict());
        assertEquals(List.of("record-integrity"),
                result.provenIntegrityViolationCheckIds());
    }

    @Test
    void requiredIntegrityProofPassValidatesOnlyIntegrityScope() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("leader-is-valid", Kind.RECOVERY_PROOF, true, Outcome.PASS),
                check("record-integrity", Kind.INTEGRITY_PROOF, true, Outcome.PASS)));

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED,
                result.dataIntegrityVerdict());
        assertEquals(1, result.requiredIntegrityChecksPassed());
        assertEquals(1, result.requiredIntegrityChecksTotal());
    }

    @Test
    void requiredIntegrityErrorDoesNotEraseRecoveryResult() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("leader-is-valid", Kind.RECOVERY_PROOF, true, Outcome.PASS),
                check("record-integrity", Kind.INTEGRITY_PROOF, true, Outcome.ERROR)));

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.VALIDATION_ERROR,
                result.dataIntegrityVerdict());
    }

    @Test
    void requiredIntegrityIncompleteDoesNotEraseRecoveryResult() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("leader-is-valid", Kind.RECOVERY_PROOF, true, Outcome.PASS),
                check("record-integrity", Kind.INTEGRITY_PROOF, true, Outcome.NOT_RUN)));

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.INCONCLUSIVE, result.dataIntegrityVerdict());
        assertEquals(List.of("record-integrity"), result.inconclusiveCheckIds());
    }

    @Test
    void optionalAdvisoryOutcomesDoNotBlockRecoveryValidation() {
        for (Outcome outcome : List.of(
                Outcome.WARN, Outcome.ERROR, Outcome.INCONCLUSIVE, Outcome.NOT_RUN, Outcome.PASS)) {
            VerdictResult result = VerdictEngine.decide(List.of(
                    check("recovery-proof", Kind.RECOVERY_PROOF, true, Outcome.PASS),
                    check("optional-advisory", Kind.ADVISORY, false, outcome)));

            assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict(), outcome.name());
            assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
        }
    }

    @Test
    void optionalIntegrityCheckCanStillProveViolation() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("recovery-proof", Kind.RECOVERY_PROOF, true, Outcome.PASS),
                check("optional-integrity-violation", Kind.INTEGRITY_PROOF, false,
                        Outcome.VIOLATION_PROVEN, "evidence:record")));



        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE,
                result.dataIntegrityVerdict());
    }

    @Test
    void requiredAdvisoryCheckIsRejectedAtConstruction() {
        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> check("invalid-required-advisory", Kind.ADVISORY, true, Outcome.PASS));

        assertTrue(exception.getMessage().contains("ADVISORY"));
    }

    @Test
    void evidenceGateCannotClaimAProvenFailure() {
        assertThrows(IllegalArgumentException.class,
                () -> check("invalid-gate-failure", Kind.EVIDENCE_GATE, true,
                        Outcome.VIOLATION_PROVEN, "evidence:1"));
    }

    private static CheckEvaluation evaluation(VerdictResult result, String checkId) {
        return result.checkEvaluations().stream()
                .filter(check -> check.checkId().equals(checkId))
                .findFirst()
                .orElseThrow();
    }

    private static CheckResult check(
            String id, Kind kind, boolean required, Outcome outcome, String... evidenceRefs) {
        return new CheckResult(id, kind, required, outcome,
                List.of(evidenceRefs), List.of());
    }
}
