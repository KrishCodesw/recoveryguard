package com.recoveryguard.evidence;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Pure deterministic analysis of poll attempts. It never infers gaps without a configured cadence. */
public final class ObservationGapAnalyzer {
    private ObservationGapAnalyzer() { }

    public static List<ObservationGapFinding> analyze(List<ObservationPollAttempt> input,
                                                       ObservationGapPolicy policy,
                                                       Instant evaluatedAt) {
        Objects.requireNonNull(input, "attempts are required");
        Objects.requireNonNull(policy, "policy is required");
        Objects.requireNonNull(evaluatedAt, "evaluatedAt is required");
        List<ObservationPollAttempt> attempts = input.stream()
                .sorted(Comparator.comparingInt(ObservationPollAttempt::attemptIndex)).toList();
        List<ObservationGapFinding> findings = new ArrayList<>();
        Map<Instant, ObservationPollAttempt> samples = new HashMap<>();
        int previousIndex = -1;
        Instant previousStart = null;
        Instant previousCompletedAt = null;
        for (ObservationPollAttempt attempt : attempts) {
            if (attempt.attemptIndex() == previousIndex) throw new IllegalArgumentException("duplicate poll attempt index");
            if (previousStart == null && attempt.attemptIndex() > 0) {
                long missing = attempt.attemptIndex();
                findings.add(finding(ObservationGapFinding.Type.MISSING_POLL, 0,
                        attempt.startedAt(), List.of("poll-attempt:0",
                                "poll-attempt:" + attempt.attemptIndex()),
                        missing + " initial poll attempt(s) are missing."));
            }
            if (previousStart != null && attempt.startedAt().isBefore(previousStart)) {
                throw new IllegalArgumentException("poll attempts have conflicting start-time order");
            }
            if (previousStart != null) {
                long missing = Math.max(0, attempt.attemptIndex() - previousIndex - 1);
                if (missing > 0) findings.add(finding(ObservationGapFinding.Type.MISSING_POLL,
                        previousIndex + 1, attempt.startedAt(), List.of("poll-attempt:" + previousIndex,
                        "poll-attempt:" + attempt.attemptIndex()), missing + " scheduled poll attempt(s) are missing."));
                if (policy.expectedCadence() != null && previousCompletedAt != null && missing == 0) {
                    long elapsed = Duration.between(previousCompletedAt, attempt.startedAt()).toMillis();
                    long cadence = policy.expectedCadence().toMillis();
                    long toleratedIdleDelay = Math.max((long) (cadence * 1.5), 1_000L);
                    if (elapsed > toleratedIdleDelay) findings.add(finding(
                            ObservationGapFinding.Type.MISSING_POLL, attempt.attemptIndex(), attempt.startedAt(),
                            List.of("poll-attempt:" + previousIndex, "poll-attempt:" + attempt.attemptIndex()),
                            "Observed poll starts exceed the configured cadence."));
                }
            }
            if (attempt.status() == ObservationPollAttempt.Status.FAILED) findings.add(finding(
                    ObservationGapFinding.Type.FAILED_POLL, attempt.attemptIndex(), attempt.completedAt(),
                    List.of("poll-attempt:" + attempt.attemptIndex()), attempt.error()));
            if (attempt.status() == ObservationPollAttempt.Status.PARTIAL) findings.add(finding(
                    ObservationGapFinding.Type.PARTIAL_COLLECTION, attempt.attemptIndex(), attempt.completedAt(),
                    List.of("poll-attempt:" + attempt.attemptIndex()), "One or more metadata sources were incomplete."));
            for (ObservationSourceResult source : attempt.sources()) {
                if (source.status() == ObservationSourceResult.Status.COMPLETE) continue;
                ObservationGapFinding.Type type = switch (source.status()) {
                    case FAILED -> ObservationGapFinding.Type.SOURCE_FAILURE;
                    case PARTIAL -> ObservationGapFinding.Type.SOURCE_PARTIAL;
                    case UNAVAILABLE, UNSUPPORTED -> ObservationGapFinding.Type.SOURCE_UNAVAILABLE;
                    case COMPLETE -> throw new IllegalStateException("complete source skipped");
                };
                Instant sourceObservedAt = source.completedAt() == null
                        ? attempt.completedAt() : source.completedAt();
                List<String> refs = new java.util.ArrayList<>();
                refs.add("poll-attempt:" + attempt.attemptIndex());
                if (source.evidenceRef() != null) refs.add(source.evidenceRef());
                String detail = "Source '" + source.source() + "' status=" + source.status()
                        + (source.detail() == null ? "" : ": " + source.detail());
                findings.add(finding(type, attempt.attemptIndex(), sourceObservedAt,
                        refs, detail));
            }
            if (attempt.sampleAt() != null) {
                ObservationPollAttempt prior = samples.putIfAbsent(attempt.sampleAt(), attempt);
                if (prior != null && !Objects.equals(prior.snapshotRef(), attempt.snapshotRef())) {
                    findings.add(finding(ObservationGapFinding.Type.CONFLICTING_SNAPSHOT,
                            attempt.attemptIndex(), attempt.sampleAt(),
                            List.of("poll-attempt:" + prior.attemptIndex(), "poll-attempt:" + attempt.attemptIndex()),
                            "Different snapshots have the same sample timestamp."));
                }
                if (policy.maximumSampleAge() != null
                        && Duration.between(attempt.sampleAt(), evaluatedAt).compareTo(policy.maximumSampleAge()) > 0) {
                    findings.add(finding(ObservationGapFinding.Type.STALE_SAMPLE, attempt.attemptIndex(),
                            attempt.sampleAt(), List.of("poll-attempt:" + attempt.attemptIndex()),
                            "Sample exceeds the configured maximum age."));
                }
            }
            previousIndex = attempt.attemptIndex();
            previousStart = attempt.startedAt();
            previousCompletedAt = attempt.completedAt();
        }
        return findings.stream().sorted(Comparator.comparing(ObservationGapFinding::observedAt)
                .thenComparing(f -> f.type().name()).thenComparingInt(ObservationGapFinding::attemptIndex)).toList();
    }

    private static ObservationGapFinding finding(ObservationGapFinding.Type type, int index,
                                                   Instant at, List<String> refs, String detail) {
        return new ObservationGapFinding(type, index, at, refs.stream().sorted().toList(), detail);
    }
}
