package com.recoveryguard.engine;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable output from the pure verdict decision function.
 *
 * Counts, check ID lists, and check evaluations are derived by the engine.
 */
public record VerdictResult(
        Verdict verdict,
        int requiredChecksPassed,
        int requiredChecksTotal,
        List<String> provenViolationCheckIds,
        List<String> errorCheckIds,
        List<String> inconclusiveCheckIds,
        List<String> limitations,
        List<CheckEvaluation> checkEvaluations) {

    public VerdictResult {
        Objects.requireNonNull(verdict, "verdict must not be null");
        if (requiredChecksPassed < 0
                || requiredChecksTotal < 0
                || requiredChecksPassed > requiredChecksTotal) {
            throw new IllegalArgumentException("invalid required check counts");
        }
        provenViolationCheckIds = List.copyOf(provenViolationCheckIds);
        errorCheckIds = List.copyOf(errorCheckIds);
        inconclusiveCheckIds = List.copyOf(inconclusiveCheckIds);
        limitations = List.copyOf(limitations);
        checkEvaluations = List.copyOf(checkEvaluations);

        Set<String> evaluationIds = new HashSet<>();
        for (CheckEvaluation evaluation : checkEvaluations) {
            if (!evaluationIds.add(evaluation.checkId())) {
                throw new IllegalArgumentException(
                        "duplicate check evaluation: " + evaluation.checkId());
            }
        }
    }
}
