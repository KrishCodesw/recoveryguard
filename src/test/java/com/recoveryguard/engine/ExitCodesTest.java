package com.recoveryguard.engine;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ExitCodesTest {
    private static VerdictResult result(Verdict recovery, DataIntegrityVerdict integrity) {
        return new VerdictResult(recovery, integrity, 0, 0, 0, 0,
                List.of(), List.of(), List.of(), List.of(), List.of(), List.of(), List.of());
    }

    @Test
    void publishesTheInvalidInputExitCode() {
        assertEquals(30, ExitCodes.INVALID_INPUT);
        assertEquals(40, ExitCodes.EXECUTION_ERROR);
    }

    @Test
    void returnsZeroOnlyWhenBothScopesAreValidated() {
        assertEquals(0, ExitCodes.from(result(
                Verdict.RECOVERY_VALIDATED, DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED)));
    }

    @Test
    void provenFailureTakesPrecedence() {
        assertEquals(10, ExitCodes.from(result(
                Verdict.RECOVERY_FAILURE, DataIntegrityVerdict.INCONCLUSIVE)));
        assertEquals(10, ExitCodes.from(result(
                Verdict.RECOVERY_VALIDATED, DataIntegrityVerdict.DATA_INTEGRITY_FAILURE)));
    }

    @Test
    void inconclusiveNotObservedAndUnassessedReturnTwenty() {
        assertEquals(20, ExitCodes.from(result(
                Verdict.INCONCLUSIVE, DataIntegrityVerdict.NOT_ASSESSED)));
        assertEquals(20, ExitCodes.from(result(
                Verdict.RECOVERY_NOT_OBSERVED, DataIntegrityVerdict.NOT_ASSESSED)));
        assertEquals(20, ExitCodes.from(result(
                Verdict.RECOVERY_VALIDATED, DataIntegrityVerdict.NOT_ASSESSED)));
    }

    @Test
    void validationErrorsReturnForty() {
        assertEquals(40, ExitCodes.from(result(
                Verdict.VALIDATION_ERROR, DataIntegrityVerdict.NOT_ASSESSED)));
        assertEquals(40, ExitCodes.from(result(
                Verdict.RECOVERY_VALIDATED, DataIntegrityVerdict.VALIDATION_ERROR)));
    }
}
