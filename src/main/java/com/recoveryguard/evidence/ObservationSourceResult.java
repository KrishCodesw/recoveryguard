package com.recoveryguard.evidence;

import java.util.Objects;

/** Result of collecting one independently requested Kafka metadata source. */
public record ObservationSourceResult(String source, Status status, String evidenceRef, String detail) {
    public enum Status { COMPLETE, PARTIAL, FAILED, UNAVAILABLE }

    public ObservationSourceResult {
        if (source == null || source.isBlank()) throw new IllegalArgumentException("source is required");
        Objects.requireNonNull(status, "status is required");
        if (evidenceRef != null && evidenceRef.isBlank()) throw new IllegalArgumentException("evidenceRef cannot be blank");
        if (detail != null && detail.isBlank()) throw new IllegalArgumentException("detail cannot be blank");
        if ((status == Status.FAILED || status == Status.PARTIAL || status == Status.UNAVAILABLE)
                && detail == null) throw new IllegalArgumentException("non-complete source result requires detail");
    }
}
