package com.recoveryguard.engine;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VerdictEngineTraceabilityTest {

    @Test
    void resultRetainsEveryCheckAndItsEvidenceReferences() {
        VerdictResult result = VerdictEngine.decide(List.of(
                new CheckResult(
                        "z-integrity",
                        Kind.INTEGRITY_PROOF,
                        true,
                        Outcome.PASS,
                        List.of("observation:2", "timeline:4"),
                        List.of("metadata snapshot is not atomic")),
                new CheckResult(
                        "a-evidence-gate",
                        Kind.EVIDENCE_GATE,
                        true,
                        Outcome.PASS,
                        List.of("investigation:abc"),
                        List.of())));

        assertEquals(List.of("a-evidence-gate", "z-integrity"),
                result.checkEvaluations().stream()
                        .map(CheckEvaluation::checkId)
                        .toList());

        CheckEvaluation integrity = result.checkEvaluations().get(1);
        assertEquals(List.of("observation:2", "timeline:4"), integrity.evidenceRefs());
        assertEquals(List.of("metadata snapshot is not atomic"), integrity.limitations());
        assertEquals(2, result.checkEvaluations().size());
    }

    @Test
    void violationResultRetainsTheEvidenceThatSupportsTheViolation() {
        VerdictResult result = VerdictEngine.decide(List.of(
                new CheckResult(
                        "required-proof",
                        Kind.INTEGRITY_PROOF,
                        true,
                        Outcome.PASS,
                        List.of("ledger:baseline"),
                        List.of()),
                new CheckResult(
                        "record-invariant",
                        Kind.INTEGRITY_PROOF,
                        false,
                        Outcome.VIOLATION_PROVEN,
                        List.of("ledger:expected", "ledger:observed"),
                        List.of("Controlled Lab evidence only"))));

        assertEquals(Verdict.DATA_INTEGRITY_FAILURE, result.verdict());
        CheckEvaluation violation = result.checkEvaluations().stream()
                .filter(check -> check.checkId().equals("record-invariant"))
                .findFirst()
                .orElseThrow();

        assertEquals(List.of("ledger:expected", "ledger:observed"),
                violation.evidenceRefs());
        assertEquals(List.of("record-invariant"), result.provenViolationCheckIds());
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
