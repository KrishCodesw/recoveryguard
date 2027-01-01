package com.recoveryguard.persistence;

import java.time.Instant;
import java.util.Objects;

/** Immutable audit record retained independently of investigation deletion. */
public record AuditEvent(
        long eventId,
        Instant occurredAt,
        String actor,
        AuditAction action,
        String resourceType,
        String resourceId,
        AuditOutcome outcome,
        String detail
) {
    public AuditEvent {
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        if (actor == null || actor.isBlank()) {
            throw new IllegalArgumentException("actor cannot be blank");
        }
        Objects.requireNonNull(action, "action is required");
        if (resourceType == null || resourceType.isBlank()) {
            throw new IllegalArgumentException("resourceType cannot be blank");
        }
        Objects.requireNonNull(outcome, "outcome is required");
    }

    public enum AuditAction {
        ACCESS,
        EXPORT,
        IMPORT,
        DELETE,
        CONFIG_CHANGE,
        BACKUP,
        RESTORE,
        ENCRYPTION_FAILURE,
        AUTHORIZATION_DENIED
    }

    public enum AuditOutcome {
        SUCCESS,
        DENIED,
        FAILURE
    }
}
