package com.recoveryguard.engine;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Pure, deterministic verdict decision function.
 *
 * Recovery and data-integrity checks are evaluated in separate scopes.
 * No Kafka, storage, clock, logging, environment, network, or mutable global
 * dependencies are used.
 */
public final class VerdictEngine {

    private VerdictEngine() {
    }

    public static VerdictResult decide(List<CheckResult> inputChecks) {
        Objects.requireNonNull(inputChecks, "inputChecks must not be null");
        List<CheckResult> checks = List.copyOf(inputChecks);
        ensureUniqueCheckIds(checks);

        List<CheckResult> recoveryChecks = checks.stream()
                .filter(check -> check.kind() == Kind.EVIDENCE_GATE
                        || check.kind() == Kind.RECOVERY_PROOF)
                .toList();
        List<CheckResult> requiredRecoveryChecks = recoveryChecks.stream()
                .filter(CheckResult::required)
                .toList();

        List<CheckResult> requiredIntegrityChecks = checks.stream()
                .filter(check -> check.kind() == Kind.INTEGRITY_PROOF)
                .filter(CheckResult::required)
                .toList();

        List<String> provenRecoveryFailures = sortedIds(
                checks, Kind.RECOVERY_PROOF, Outcome.VIOLATION_PROVEN);
        List<String> provenIntegrityViolations = sortedIds(
                checks, Kind.INTEGRITY_PROOF, Outcome.VIOLATION_PROVEN);

        Verdict recoveryVerdict = decideRecoveryVerdict(
                requiredRecoveryChecks, provenRecoveryFailures);
        DataIntegrityVerdict integrityVerdict = decideDataIntegrityVerdict(
                requiredIntegrityChecks, provenIntegrityViolations);

        return result(
                recoveryVerdict,
                integrityVerdict,
                checks,
                requiredRecoveryChecks,
                requiredIntegrityChecks,
                provenRecoveryFailures,
                provenIntegrityViolations);
    }

    private static Verdict decideRecoveryVerdict(
            List<CheckResult> requiredChecks,
            List<String> provenRecoveryFailures) {

        // A proven recovery failure must not be hidden by an execution error.
        if (!provenRecoveryFailures.isEmpty()) {
            return Verdict.RECOVERY_FAILURE;
        }

        if (hasRequiredOutcome(requiredChecks, Outcome.ERROR)) {
            return Verdict.VALIDATION_ERROR;
        }

        if (hasRequiredIncompleteOutcome(requiredChecks)) {
            return Verdict.INCONCLUSIVE;
        }

        boolean hasRequiredRecoveryProof = requiredChecks.stream()
                .anyMatch(check -> check.kind() == Kind.RECOVERY_PROOF);
        if (!hasRequiredRecoveryProof) {
            // Evidence gates alone cannot prove that Kafka recovered correctly.
            return Verdict.INCONCLUSIVE;
        }
        if (hasRequiredOutcome(requiredChecks, Outcome.NOT_OBSERVED)) {
            return Verdict.RECOVERY_NOT_OBSERVED;
        }

        return Verdict.RECOVERY_VALIDATED;
    }

    private static DataIntegrityVerdict decideDataIntegrityVerdict(
            List<CheckResult> requiredChecks,
            List<String> provenIntegrityViolations) {

        // A proven integrity violation must not be hidden by an execution error.
        if (!provenIntegrityViolations.isEmpty()) {
            return DataIntegrityVerdict.DATA_INTEGRITY_FAILURE;
        }

        if (requiredChecks.isEmpty()) {
            return DataIntegrityVerdict.NOT_ASSESSED;
        }

        if (hasRequiredOutcome(requiredChecks, Outcome.ERROR)) {
            return DataIntegrityVerdict.VALIDATION_ERROR;
        }

        if (hasRequiredIncompleteOutcome(requiredChecks)) {
            return DataIntegrityVerdict.INCONCLUSIVE;
        }

        return DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED;
    }

    private static boolean hasRequiredOutcome(
            List<CheckResult> checks,
            Outcome outcome) {
        return checks.stream().anyMatch(check -> check.outcome() == outcome);
    }

    private static boolean hasRequiredIncompleteOutcome(List<CheckResult> checks) {
        return checks.stream().anyMatch(check ->
                check.outcome() == Outcome.INCONCLUSIVE
                        || check.outcome() == Outcome.NOT_RUN);
    }

    private static void ensureUniqueCheckIds(List<CheckResult> checks) {
        Set<String> ids = new HashSet<>();
        for (CheckResult check : checks) {
            if (!ids.add(check.checkId())) {
                throw new IllegalArgumentException("duplicate checkId: " + check.checkId());
            }
        }
    }

    private static List<String> sortedIds(
            List<CheckResult> checks,
            Kind kind,
            Outcome outcome) {
        return checks.stream()
                .filter(check -> check.kind() == kind && check.outcome() == outcome)
                .map(CheckResult::checkId)
                .sorted()
                .toList();
    }

    private static VerdictResult result(
            Verdict recoveryVerdict,
            DataIntegrityVerdict integrityVerdict,
            List<CheckResult> allChecks,
            List<CheckResult> requiredRecoveryChecks,
            List<CheckResult> requiredIntegrityChecks,
            List<String> provenRecoveryFailures,
            List<String> provenIntegrityViolations) {

        int requiredRecoveryPassed = countPassed(requiredRecoveryChecks);
        int requiredIntegrityPassed = countPassed(requiredIntegrityChecks);

        List<String> errors = allChecks.stream()
                .filter(check -> check.outcome() == Outcome.ERROR)
                .map(CheckResult::checkId)
                .sorted()
                .toList();

        List<String> inconclusive = allChecks.stream()
                .filter(check -> check.outcome() == Outcome.INCONCLUSIVE
                        || check.outcome() == Outcome.NOT_RUN)
                .map(CheckResult::checkId)
                .sorted()
                .toList();
        List<String> notObserved = allChecks.stream()
                .filter(check -> check.outcome() == Outcome.NOT_OBSERVED)
                .map(CheckResult::checkId)
                .sorted()
                .toList();

        List<String> limitations = allChecks.stream()
                .flatMap(check -> check.limitations().stream())
                .distinct()
                .sorted()
                .toList();

        List<CheckEvaluation> evaluations = allChecks.stream()
                .map(check -> new CheckEvaluation(
                        check.checkId(),
                        check.kind(),
                        check.required(),
                        check.outcome(),
                        check.evidenceRefs(),
                        check.limitations()))
                .sorted((left, right) -> left.checkId().compareTo(right.checkId()))
                .toList();

        return new VerdictResult(
                recoveryVerdict,
                integrityVerdict,
                requiredRecoveryPassed,
                requiredRecoveryChecks.size(),
                requiredIntegrityPassed,
                requiredIntegrityChecks.size(),
                provenRecoveryFailures,
                provenIntegrityViolations,
                errors,
                inconclusive,
                notObserved,
                limitations,
                evaluations);
    }

    private static int countPassed(List<CheckResult> checks) {
        return (int) checks.stream()
                .filter(check -> check.outcome() == Outcome.PASS)
                .count();
    }
}
