package com.recoveryguard.engine;

/**
 * Result for the Kafka recovery-validation scope.
 *
 * Data integrity has a separate result in {@link DataIntegrityVerdict}.
 */
public enum Verdict {
    RECOVERY_VALIDATED,
    RECOVERY_FAILURE,
    RECOVERY_NOT_OBSERVED,
    INCONCLUSIVE,
    VALIDATION_ERROR
}
