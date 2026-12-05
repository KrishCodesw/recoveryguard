package com.recoveryguard.engine;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class VerdictEnginePropertiesTest {

    @Test
    void integrityFailureIsIndependentOfRecoveryOutcomeAndInputOrder() {
        List<CheckResult> base = List.of(
                check("recovery-proof", Kind.RECOVERY_PROOF, true,
                        Outcome.PASS, "recovery:evidence"),
                check("recovery-error", Kind.EVIDENCE_GATE, true, Outcome.ERROR),
                check("recovery-inconclusive", Kind.EVIDENCE_GATE, true,
                        Outcome.INCONCLUSIVE),
                check("integrity-violation", Kind.INTEGRITY_PROOF, false,
                        Outcome.VIOLATION_PROVEN, "integrity:evidence"));

        for (List<CheckResult> permutation : permutations(base)) {
            VerdictResult result = VerdictEngine.decide(permutation);
            assertEquals(Verdict.VALIDATION_ERROR, result.verdict());
            assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE,
                    result.dataIntegrityVerdict());
        }
    }

    @Test
    void decisionIsInvariantToInputOrderForClosedCases() {
        List<CheckResult> base = List.of(
                check("recovery-proof", Kind.RECOVERY_PROOF, true,
                        Outcome.PASS, "recovery:evidence"),
                check("required-gate", Kind.EVIDENCE_GATE, true, Outcome.PASS),
                check("integrity-proof", Kind.INTEGRITY_PROOF, true, Outcome.PASS,
                        "integrity:evidence"),
                check("advisory-warn", Kind.ADVISORY, false, Outcome.WARN),
                check("advisory-error", Kind.ADVISORY, false, Outcome.ERROR));

        Verdict expectedRecovery = VerdictEngine.decide(base).verdict();
        DataIntegrityVerdict expectedIntegrity =
                VerdictEngine.decide(base).dataIntegrityVerdict();

        for (List<CheckResult> permutation : permutations(base)) {
            VerdictResult result = VerdictEngine.decide(permutation);
            assertEquals(expectedRecovery, result.verdict());
            assertEquals(expectedIntegrity, result.dataIntegrityVerdict());
        }
    }

    @Test
    void optionalAdvisoryNoiseNeverChangesEitherScope() {
        List<Outcome> optionalOutcomes = List.of(
                Outcome.PASS, Outcome.WARN, Outcome.ERROR,
                Outcome.INCONCLUSIVE, Outcome.NOT_RUN);

        for (Outcome outcome : optionalOutcomes) {
            VerdictResult result = VerdictEngine.decide(List.of(
                    check("recovery-proof", Kind.RECOVERY_PROOF, true,
                            Outcome.PASS, "recovery:evidence"),
                    check("integrity-proof", Kind.INTEGRITY_PROOF, true,
                            Outcome.PASS, "integrity:evidence"),
                    check("optional", Kind.ADVISORY, false, outcome)));

            assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
            assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED,
                    result.dataIntegrityVerdict());
        }
    }

    @Test
    void requiredRecoveryErrorTakesPrecedenceOverIncompleteChecks() {
        Outcome[] outcomes = {
                Outcome.PASS, Outcome.ERROR, Outcome.INCONCLUSIVE, Outcome.NOT_RUN
        };

        for (Outcome proof : outcomes) {
            for (Outcome gateA : outcomes) {
                for (Outcome gateB : outcomes) {
                    List<CheckResult> checks = List.of(
                            check("required-recovery-proof", Kind.RECOVERY_PROOF, true,
                                    proof, "recovery:evidence"),
                            check("required-gate-a", Kind.EVIDENCE_GATE, true, gateA),
                            check("required-gate-b", Kind.EVIDENCE_GATE, true, gateB));

                    boolean hasError = List.of(proof, gateA, gateB).contains(Outcome.ERROR);
                    boolean hasIncomplete = List.of(proof, gateA, gateB).contains(Outcome.INCONCLUSIVE)
                            || List.of(proof, gateA, gateB).contains(Outcome.NOT_RUN);

                    Verdict expected = hasError
                            ? Verdict.VALIDATION_ERROR
                            : hasIncomplete ? Verdict.INCONCLUSIVE : Verdict.RECOVERY_VALIDATED;

                    assertEquals(expected, VerdictEngine.decide(checks).verdict());
                }
            }
        }
    }

    @Test
    void notObservedRecoveryTransitionHasAnExplicitVerdict() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("transition-not-observed", Kind.RECOVERY_PROOF, true,
                        Outcome.NOT_OBSERVED, "timeline:cluster:1")));

        assertEquals(Verdict.RECOVERY_NOT_OBSERVED, result.verdict());
    }

    @Test
    void recoveryFailureAndIntegrityFailureRemainSeparate() {
        VerdictResult result = VerdictEngine.decide(List.of(
                check("recovery-failure", Kind.RECOVERY_PROOF, false,
                        Outcome.VIOLATION_PROVEN, "recovery:evidence"),
                check("integrity-failure", Kind.INTEGRITY_PROOF, false,
                        Outcome.VIOLATION_PROVEN, "integrity:evidence")));

        assertEquals(Verdict.RECOVERY_FAILURE, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_FAILURE,
                result.dataIntegrityVerdict());
    }

    private static List<List<CheckResult>> permutations(List<CheckResult> values) {
        List<List<CheckResult>> result = new ArrayList<>();
        permute(new ArrayList<>(values), 0, result);
        return result;
    }

    private static void permute(
            List<CheckResult> values, int index, List<List<CheckResult>> result) {
        if (index == values.size()) {
            result.add(List.copyOf(values));
            return;
        }
        for (int current = index; current < values.size(); current++) {
            Collections.swap(values, index, current);
            permute(values, index + 1, result);
            Collections.swap(values, index, current);
        }
    }

    private static CheckResult check(
            String id, Kind kind, boolean required, Outcome outcome, String... evidenceRefs) {
        return new CheckResult(id, kind, required, outcome,
                List.of(evidenceRefs), List.of());
    }
}
