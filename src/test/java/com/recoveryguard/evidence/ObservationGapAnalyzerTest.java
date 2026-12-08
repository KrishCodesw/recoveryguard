package com.recoveryguard.evidence;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ObservationGapAnalyzerTest {
    private static final Instant T0 = Instant.parse("2026-12-08T00:00:00Z");

    @Test
    void reportsMissingPollIndexesWithoutCadenceAndElapsedGapsWithCadence() {
        var attempts = List.of(complete(0, T0, "s0"), complete(2, T0.plusSeconds(2), "s2"));
        assertEquals(1, ObservationGapAnalyzer.analyze(attempts,
                new ObservationGapPolicy(null, null), T0.plusSeconds(2)).size());
        assertEquals(1, ObservationGapAnalyzer.analyze(attempts,
                new ObservationGapPolicy(Duration.ofSeconds(1), null), T0.plusSeconds(2)).size());
        assertEquals(1, ObservationGapAnalyzer.analyze(
                List.of(complete(2, T0.plusSeconds(3), "late-first")),
                new ObservationGapPolicy(null, null), T0.plusSeconds(4)).size());
        var contiguous = List.of(complete(0, T0, "s0"),
                complete(1, T0.plusSeconds(3), "s1"));
        assertTrue(ObservationGapAnalyzer.analyze(contiguous,
                new ObservationGapPolicy(null, null), T0.plusSeconds(4)).isEmpty());
        assertEquals(1, ObservationGapAnalyzer.analyze(contiguous,
                new ObservationGapPolicy(Duration.ofSeconds(1), null), T0.plusSeconds(4)).size());
    }

    @Test
    void cadenceMeasuresIdleDelayAfterPollCompletion() {
        var slowPoll = new ObservationPollAttempt(0, T0, T0.plusSeconds(5),
                ObservationPollAttempt.Status.COMPLETE, T0.plusSeconds(2),
                List.of(new ObservationSourceResult("cluster",
                        ObservationSourceResult.Status.COMPLETE, "slow-snapshot", null)),
                "slow-snapshot", null);
        var next = complete(1, T0.plusSeconds(5).plusMillis(100), "next-snapshot");
        assertTrue(ObservationGapAnalyzer.analyze(List.of(slowPoll, next),
                new ObservationGapPolicy(Duration.ofMillis(200), null),
                T0.plusSeconds(6)).isEmpty());

        var idleGap = complete(1, T0.plusSeconds(2), "idle-gap-snapshot");
        assertTrue(ObservationGapAnalyzer.analyze(List.of(complete(0, T0, "first"), idleGap),
                new ObservationGapPolicy(Duration.ofMillis(200), null),
                T0.plusSeconds(3)).stream()
                .anyMatch(finding -> finding.type() == ObservationGapFinding.Type.MISSING_POLL));
    }

    @Test
    void reportsFailedPartialAndStaleAttempts() {
        var failed = new ObservationPollAttempt(1, T0, T0.plusMillis(10),
                ObservationPollAttempt.Status.FAILED, null,
                List.of(new ObservationSourceResult("metadata", ObservationSourceResult.Status.FAILED,
                        null, "timeout")), null, "timeout");
        var partial = new ObservationPollAttempt(2, T0.plusSeconds(1), T0.plusSeconds(1).plusMillis(10),
                ObservationPollAttempt.Status.PARTIAL, T0.plusSeconds(1),
                List.of(new ObservationSourceResult("topics", ObservationSourceResult.Status.FAILED,
                        null, "authorization denied")), null, null);
        var findings = ObservationGapAnalyzer.analyze(List.of(failed, partial),
                new ObservationGapPolicy(null, Duration.ofMillis(500)), T0.plusSeconds(3));
        assertTrue(findings.stream().anyMatch(f -> f.type() == ObservationGapFinding.Type.FAILED_POLL));
        assertTrue(findings.stream().anyMatch(f -> f.type() == ObservationGapFinding.Type.PARTIAL_COLLECTION));
        assertTrue(findings.stream().anyMatch(f -> f.type() == ObservationGapFinding.Type.STALE_SAMPLE));
    }

    @Test
    void sortsResultsDeterministicallyAndDetectsConflictingSamples() {
        var a = complete(0, T0, "snapshot-a");
        var b = new ObservationPollAttempt(1, T0, T0.plusMillis(5),
                ObservationPollAttempt.Status.COMPLETE, T0,
                List.of(new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE,
                        "snapshot-b", null)), "snapshot-b", null);
        var first = ObservationGapAnalyzer.analyze(List.of(b, a),
                new ObservationGapPolicy(null, null), T0.plusSeconds(1));
        var second = ObservationGapAnalyzer.analyze(List.of(a, b),
                new ObservationGapPolicy(null, null), T0.plusSeconds(1));
        assertEquals(first, second);
        assertEquals(ObservationGapFinding.Type.CONFLICTING_SNAPSHOT, first.get(0).type());
    }

    @Test
    void canonicalizesSourceOrderAndRejectsDuplicateSources() {
        var attempt = new ObservationPollAttempt(0, T0, T0.plusSeconds(1),
                ObservationPollAttempt.Status.COMPLETE, T0.plusMillis(500),
                List.of(
                        new ObservationSourceResult("topics", ObservationSourceResult.Status.COMPLETE, "topics-ref", null),
                        new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE, "cluster-ref", null)),
                "snapshot-0", null);
        assertEquals(List.of("cluster", "topics"),
                attempt.sources().stream().map(ObservationSourceResult::source).toList());

        assertThrows(IllegalArgumentException.class, () -> new ObservationPollAttempt(
                0, T0, T0.plusSeconds(1), ObservationPollAttempt.Status.COMPLETE, T0,
                List.of(
                        new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE, "a", null),
                        new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE, "b", null)),
                "snapshot-0", null));
    }

    private static ObservationPollAttempt complete(int index, Instant at, String ref) {
        return new ObservationPollAttempt(index, at, at.plusMillis(5),
                ObservationPollAttempt.Status.COMPLETE, at,
                List.of(new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE, ref, null)),
                ref, null);
    }
}
