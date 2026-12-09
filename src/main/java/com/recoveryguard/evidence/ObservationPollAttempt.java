package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Immutable evidence for one scheduled metadata poll attempt. */
public record ObservationPollAttempt(
        int attemptIndex,
        Instant startedAt,
        Instant completedAt,
        Status status,
        Instant sampleAt,
        List<ObservationSourceResult> sources,
        String snapshotRef,
        String error) {
    public enum Status { COMPLETE, PARTIAL, FAILED }

    public ObservationPollAttempt {
        if (attemptIndex < 0) throw new IllegalArgumentException("attemptIndex cannot be negative");
        Objects.requireNonNull(startedAt, "startedAt is required");
        Objects.requireNonNull(completedAt, "completedAt is required");
        Objects.requireNonNull(status, "status is required");
        if (completedAt.isBefore(startedAt)) throw new IllegalArgumentException("completedAt precedes startedAt");
        sources = Objects.requireNonNull(sources, "sources are required").stream()
                .peek(source -> Objects.requireNonNull(source, "sources cannot contain null"))
                .sorted(java.util.Comparator.comparing(ObservationSourceResult::source))
                .toList();
        if (sources.stream().map(ObservationSourceResult::source).distinct().count() != sources.size()) {
            throw new IllegalArgumentException("source names must be unique within a poll attempt");
        }
        if (snapshotRef != null && snapshotRef.isBlank()) throw new IllegalArgumentException("snapshotRef cannot be blank");
        if (error != null && error.isBlank()) throw new IllegalArgumentException("error cannot be blank");
        if (sampleAt != null && (sampleAt.isBefore(startedAt) || sampleAt.isAfter(completedAt))) {
            throw new IllegalArgumentException("sampleAt must be within the poll attempt window");
        }
        if (status == Status.COMPLETE && (sampleAt == null || snapshotRef == null || error != null
                || sources.isEmpty()
                || sources.stream().anyMatch(source -> source.status() != ObservationSourceResult.Status.COMPLETE))) {
            throw new IllegalArgumentException("COMPLETE attempt requires a sample, snapshot, and complete sources");
        }
        if (status == Status.PARTIAL && (sources.isEmpty()
                || sources.stream().allMatch(source -> source.status() == ObservationSourceResult.Status.COMPLETE)
                || (sampleAt == null) != (snapshotRef == null))) {
            throw new IllegalArgumentException(
                    "PARTIAL attempt requires an incomplete source and matching optional sample/snapshot references");
        }
        if (status == Status.FAILED && (error == null || snapshotRef != null || sampleAt != null
                || sources.stream().noneMatch(source -> source.status() == ObservationSourceResult.Status.FAILED))) {
            throw new IllegalArgumentException("FAILED attempt requires a failure source and no snapshot");
        }
    }
}
