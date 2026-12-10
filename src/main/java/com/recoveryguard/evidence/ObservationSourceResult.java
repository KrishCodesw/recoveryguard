package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Objects;

/** Result and timing evidence for one independently requested Kafka metadata source. */
public record ObservationSourceResult(
        String source,
        Status status,
        String evidenceRef,
        String detail,
        Instant startedAt,
        Instant completedAt) {
    public enum Status { COMPLETE, PARTIAL, FAILED, UNAVAILABLE, UNSUPPORTED }

    public ObservationSourceResult(String source, Status status, String evidenceRef, String detail) {
        this(source, status, evidenceRef, detail, null, null);
    }

    public ObservationSourceResult {
        if (source == null || source.isBlank()) throw new IllegalArgumentException("source is required");
        Objects.requireNonNull(status, "status is required");
        if (evidenceRef != null && evidenceRef.isBlank()) throw new IllegalArgumentException("evidenceRef cannot be blank");
        if (detail != null && detail.isBlank()) throw new IllegalArgumentException("detail cannot be blank");
        if ((status == Status.FAILED || status == Status.PARTIAL || status == Status.UNAVAILABLE
                || status == Status.UNSUPPORTED)
                && detail == null) throw new IllegalArgumentException("non-complete source result requires detail");
        if ((startedAt == null) != (completedAt == null)) {
            throw new IllegalArgumentException("source timing requires both start and completion timestamps");
        }
        if (startedAt != null && completedAt.isBefore(startedAt)) {
            throw new IllegalArgumentException("source completion precedes source start");
        }
    }
}
