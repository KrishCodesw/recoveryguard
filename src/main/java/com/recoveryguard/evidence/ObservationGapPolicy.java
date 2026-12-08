package com.recoveryguard.evidence;

import java.time.Duration;

/** Explicit observation schedule and sample-age limits. Null cadence disables missing-poll inference. */
public record ObservationGapPolicy(Duration expectedCadence, Duration maximumSampleAge) {
    public ObservationGapPolicy {
        if (expectedCadence != null && (expectedCadence.isZero() || expectedCadence.isNegative())) {
            throw new IllegalArgumentException("expectedCadence must be positive");
        }
        if (maximumSampleAge != null && (maximumSampleAge.isZero() || maximumSampleAge.isNegative())) {
            throw new IllegalArgumentException("maximumSampleAge must be positive");
        }
    }
}
