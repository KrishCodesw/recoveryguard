package com.recoveryguard.engine;

/** Result for the independent record-level data-integrity scope. */
public enum DataIntegrityVerdict {
    /** No required independent record-integrity check was evaluated. */
    NOT_ASSESSED,

    /** All required independent record-integrity checks passed. */
    DATA_INTEGRITY_VALIDATED,

    /** Evidence proves that a declared record-integrity invariant was violated. */
    DATA_INTEGRITY_FAILURE,

    /** Required record-integrity evidence was incomplete or unavailable. */
    INCONCLUSIVE,

    /** A required record-integrity check could not execute correctly. */
    VALIDATION_ERROR
}
