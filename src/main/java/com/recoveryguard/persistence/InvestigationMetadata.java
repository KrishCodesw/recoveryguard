package com.recoveryguard.persistence;

import java.time.Instant;
import java.util.UUID;

/** Immutable metadata for one RecoveryGuard investigation. */
public record InvestigationMetadata(
        UUID investigationId,
        UUID captureId,
        Integer requestedObservationCount,
        String clusterId,
        InvestigationStatus status,
        Instant createdAt,
        Instant startedAt,
        Instant completedAt,
        int schemaVersion,
        String productVersion
) {
    public InvestigationMetadata {
        if (investigationId == null || clusterId == null || clusterId.isBlank()
                || status == null || createdAt == null || startedAt == null
                || schemaVersion < 1 || productVersion == null || productVersion.isBlank()) {
            throw new IllegalArgumentException("investigation metadata is incomplete");
        }
        if (requestedObservationCount != null && requestedObservationCount < 1) {
            throw new IllegalArgumentException("requested observation count must be positive");
        }
        if (status == InvestigationStatus.COMPLETED && completedAt == null) {
            throw new IllegalArgumentException("completed investigation requires completedAt");
        }
        if (status != InvestigationStatus.COMPLETED && completedAt != null) {
            throw new IllegalArgumentException("only completed investigations can have completedAt");
        }
    }

    public InvestigationMetadata(
            UUID investigationId, String clusterId, InvestigationStatus status,
            Instant createdAt, Instant startedAt, Instant completedAt,
            int schemaVersion, String productVersion) {
        this(investigationId, null, null, clusterId, status, createdAt, startedAt,
                completedAt, schemaVersion, productVersion);
    }
}
