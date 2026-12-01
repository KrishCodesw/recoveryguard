package com.recoveryguard.engine;

/** Role of a check in the validation model. */
public enum Kind {
    /** Evaluates a declared recovery invariant and may prove recovery failure. */
    RECOVERY_PROOF,

    /** Evaluates whether required evidence is available and usable. */
    EVIDENCE_GATE,

    /** Evaluates a declared data-integrity invariant. */
    INTEGRITY_PROOF,

    /** Adds context but does not block a positive verdict by itself. */
    ADVISORY
}
