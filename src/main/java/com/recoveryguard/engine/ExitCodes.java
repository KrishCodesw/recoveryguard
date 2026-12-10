package com.recoveryguard.engine;

/** Stable process exit-code contract for final investigation results. */
public final class ExitCodes {
    public static final int VALIDATED = 0;
    public static final int FAILURE = 10;
    public static final int INCONCLUSIVE = 20;
    public static final int INVALID_INPUT = 30;
    public static final int EXECUTION_ERROR = 40;

    private ExitCodes() {}

    public static int from(VerdictResult result) {
        if (result == null) {
            throw new IllegalArgumentException("result is required");
        }
        if (result.verdict() == Verdict.RECOVERY_FAILURE
                || result.dataIntegrityVerdict() == DataIntegrityVerdict.DATA_INTEGRITY_FAILURE) {
            return FAILURE;
        }
        if (result.verdict() == Verdict.VALIDATION_ERROR
                || result.dataIntegrityVerdict() == DataIntegrityVerdict.VALIDATION_ERROR) {
            return EXECUTION_ERROR;
        }
        if (result.verdict() != Verdict.RECOVERY_VALIDATED
                || result.dataIntegrityVerdict() != DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED) {
            return INCONCLUSIVE;
        }
        return VALIDATED;
    }
}
