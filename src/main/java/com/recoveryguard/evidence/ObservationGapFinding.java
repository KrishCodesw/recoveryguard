package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** A deterministic finding that limits claims made from an observation window. */
public record ObservationGapFinding(Type type, int attemptIndex, Instant observedAt,
                                    List<String> evidenceRefs, String detail) {
    public enum Type { MISSING_POLL, FAILED_POLL, PARTIAL_COLLECTION, SOURCE_FAILURE, SOURCE_PARTIAL, SOURCE_UNAVAILABLE, STALE_SAMPLE, CONFLICTING_SNAPSHOT }

    public ObservationGapFinding {
        Objects.requireNonNull(type, "type is required");
        if (attemptIndex < -1) throw new IllegalArgumentException("attemptIndex must be -1 or greater");
        Objects.requireNonNull(observedAt, "observedAt is required");
        evidenceRefs = List.copyOf(Objects.requireNonNull(evidenceRefs, "evidenceRefs are required"));
        if (detail == null || detail.isBlank()) throw new IllegalArgumentException("detail is required");
    }
}
