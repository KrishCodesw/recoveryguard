package com.recoveryguard.engine;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VerdictEngineTraceabilityTest {

    @Test
    void resultRetainsEveryCheckAndAllEvaluationFields() {
        VerdictResult result = VerdictEngine.decide(List.of(
                new CheckResult(
                        "z-integrity",
                        Kind.INTEGRITY_PROOF,
                        true,
                        Outcome.PASS,
                        List.of("ledger:expected", "ledger:observed"),
                        List.of("Lab record comparison only")),
                new CheckResult(
                        "a-recovery-proof",
                        Kind.RECOVERY_PROOF,
                        true,
                        Outcome.PASS,
                        List.of("observation:2", "timeline:4"),
                        List.of("metadata snapshot is not atomic")),
                new CheckResult(
                        "b-evidence-gate",
                        Kind.EVIDENCE_GATE,
                        true,
                        Outcome.PASS,
                        List.of("investigation:abc"),
                        List.of())));

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED,
                result.dataIntegrityVerdict());
        assertEquals(List.of(
                        new CheckEvaluation(
                                "a-recovery-proof",
                                Kind.RECOVERY_PROOF,
                                true,
                                Outcome.PASS,
                                List.of("observation:2", "timeline:4"),
                                List.of("metadata snapshot is not atomic")),
                        new CheckEvaluation(
                                "b-evidence-gate",
                                Kind.EVIDENCE_GATE,
                                true,
                                Outcome.PASS,
                                List.of("investigation:abc"),
                                List.of()),
                        new CheckEvaluation(
                                "z-integrity",
                                Kind.INTEGRITY_PROOF,
                                true,
                                Outcome.PASS,
                                List.of("ledger:expected", "ledger:observed"),
                                List.of("Lab record comparison only"))),
                result.checkEvaluations());
    }

    @Test
    void recoveryFailureAndIntegrityFailureKeepTheirOwnEvidenceReferences() {
        VerdictResult result = VerdictEngine.decide(List.of(
                new CheckResult(
                        "recovery-condition",
                        Kind.RECOVERY_PROOF,
                        true,
                        Outcome.VIOLATION_PROVEN,
                        List.of("snapshot:final"),
                        List.of("Final leader was absent")),
                new CheckResult(
                        "record-invariant",
                        Kind.INTEGRITY_PROOF,
                        false,
                        Outcome.VIOLATION_PROVEN,
                        List.of("ledger:expected", "ledger:observed"),
                        List.of("Controlled Lab evidence only"))));

        assertEquals(Verdict.RECOVERY_FAILURE, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE,
                result.dataIntegrityVerdict());
        assertEquals(List.of("recovery-condition"),
                result.provenRecoveryFailureCheckIds());
        assertEquals(List.of("record-invariant"),
                result.provenIntegrityViolationCheckIds());

        assertEquals(new CheckEvaluation(
                        "record-invariant",
                        Kind.INTEGRITY_PROOF,
                        false,
                        Outcome.VIOLATION_PROVEN,
                        List.of("ledger:expected", "ledger:observed"),
                        List.of("Controlled Lab evidence only")),
                result.checkEvaluations().stream()
                        .filter(check -> check.checkId().equals("record-invariant"))
                        .findFirst()
                        .orElseThrow());
    }

    @Test
    void checkEvaluationDefensivelyCopiesItsLists() {
        List<String> refs = new java.util.ArrayList<>(List.of("evidence:1"));
        CheckEvaluation evaluation = new CheckEvaluation(
                "check",
                Kind.EVIDENCE_GATE,
                true,
                Outcome.PASS,
                refs,
                List.of());

        refs.add("evidence:2");

        assertEquals(List.of("evidence:1"), evaluation.evidenceRefs());
        assertThrows(UnsupportedOperationException.class,
                () -> evaluation.evidenceRefs().add("evidence:3"));
    }
}
