package com.recoveryguard.engine;

import java.util.List;
import java.util.Objects;

/**
 * Immutable, traceable evaluation of one validation check.
 *
 * Evidence references identify the inputs used by the check. They do not
 * assert that the referenced evidence proves more than the check contract.
 */
public record CheckEvaluation(
        String checkId,
        Kind kind,
        boolean required,
        Outcome outcome,
        List<String> evidenceRefs,
        List<String> limitations) {

    public CheckEvaluation {
        if (checkId == null || checkId.isBlank()) {
            throw new IllegalArgumentException("checkId must not be blank");
        }
        Objects.requireNonNull(kind, "kind must not be null");
        Objects.requireNonNull(outcome, "outcome must not be null");
        evidenceRefs = immutableNonBlankList(evidenceRefs, "evidenceRefs");
        limitations = immutableNonBlankList(limitations, "limitations");
    }

    private static List<String> immutableNonBlankList(List<String> values, String fieldName) {
        Objects.requireNonNull(values, fieldName + " must not be null");
        List<String> copy = List.copyOf(values);
        if (copy.stream().anyMatch(value -> value.isBlank())) {
            throw new IllegalArgumentException(fieldName + " must not contain blank values");
        }
        return copy;
    }
}
