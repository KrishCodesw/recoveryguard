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
        CheckResult validated = new CheckResult(
                checkId, kind, required, outcome, evidenceRefs, limitations);
        Objects.requireNonNull(validated);
        checkId = validated.checkId();
        kind = validated.kind();
        required = validated.required();
        outcome = validated.outcome();
        evidenceRefs = validated.evidenceRefs();
        limitations = validated.limitations();
    }
}
