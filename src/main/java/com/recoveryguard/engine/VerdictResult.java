package com.recoveryguard.engine;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable output from the pure verdict decision function.
 *
 * Recovery and data-integrity results are independent. A positive recovery
 * result does not imply that record integrity was assessed or validated.
 */
public record VerdictResult(
        Verdict verdict,
        DataIntegrityVerdict dataIntegrityVerdict,
        int requiredRecoveryChecksPassed,
        int requiredRecoveryChecksTotal,
        int requiredIntegrityChecksPassed,
        int requiredIntegrityChecksTotal,
        List<String> provenRecoveryFailureCheckIds,
        List<String> provenIntegrityViolationCheckIds,
        List<String> errorCheckIds,
        List<String> inconclusiveCheckIds,
        List<String> notObservedCheckIds,
        List<String> limitations,
        List<CheckEvaluation> checkEvaluations) {

    public VerdictResult {
        Objects.requireNonNull(verdict, "verdict must not be null");
        Objects.requireNonNull(dataIntegrityVerdict,
                "dataIntegrityVerdict must not be null");
        if (requiredRecoveryChecksPassed < 0
                || requiredRecoveryChecksTotal < 0
                || requiredRecoveryChecksPassed > requiredRecoveryChecksTotal) {
            throw new IllegalArgumentException("invalid required recovery check counts");
        }
        if (requiredIntegrityChecksPassed < 0
                || requiredIntegrityChecksTotal < 0
                || requiredIntegrityChecksPassed > requiredIntegrityChecksTotal) {
            throw new IllegalArgumentException("invalid required integrity check counts");
        }

        provenRecoveryFailureCheckIds = List.copyOf(provenRecoveryFailureCheckIds);
        provenIntegrityViolationCheckIds = List.copyOf(provenIntegrityViolationCheckIds);
        errorCheckIds = List.copyOf(errorCheckIds);
        inconclusiveCheckIds = List.copyOf(inconclusiveCheckIds);
        notObservedCheckIds = List.copyOf(notObservedCheckIds);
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
