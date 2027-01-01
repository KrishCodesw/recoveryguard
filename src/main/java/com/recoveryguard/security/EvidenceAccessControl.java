package com.recoveryguard.security;

import java.util.EnumSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Role policy for evidence lifecycle actions. In the local CLI, operating-system
 * identity and file permissions remain the authentication boundary; this policy
 * supplies explicit authorization checks and denial audit hooks for commands
 * that accept a role.
 */
public final class EvidenceAccessControl {
    private EvidenceAccessControl() { }

    public enum Role {
        VIEWER,
        OPERATOR,
        ADMIN
    }

    public enum Action {
        VIEW_INVESTIGATION,
        VIEW_AUDIT,
        EXPORT_EVIDENCE,
        BACKUP_RESTORE,
        DELETE_EVIDENCE,
        IMPORT_EVIDENCE,
        MANAGE_CONFIG
    }

    private static final Map<Role, Set<Action>> PERMISSIONS = Map.of(
            Role.VIEWER, EnumSet.of(Action.VIEW_INVESTIGATION, Action.VIEW_AUDIT),
            Role.OPERATOR, EnumSet.of(Action.VIEW_INVESTIGATION, Action.VIEW_AUDIT,
                    Action.EXPORT_EVIDENCE, Action.BACKUP_RESTORE),
            Role.ADMIN, EnumSet.allOf(Action.class));

    public static boolean permits(Role role, Action action) {
        if (role == null || action == null) return false;
        return PERMISSIONS.getOrDefault(role, Set.of()).contains(action);
    }

    public static void require(Role role, Action action) {
        if (!permits(role, action)) {
            throw new AccessDeniedException("role " + role + " is not permitted to " + action);
        }
    }

    public static Role roleFromEnvironment() {
        String configured = System.getenv("RECOVERYGUARD_ROLE");
        if (configured == null || configured.isBlank()) {
            return Role.VIEWER;
        }
        try {
            return Role.valueOf(configured.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("unsupported RECOVERYGUARD_ROLE value");
        }
    }

    public static String actorFromEnvironment() {
        String actor = System.getenv("RECOVERYGUARD_ACTOR");
        if (actor == null || actor.isBlank()) {
            actor = System.getProperty("user.name", "local-operator");
        }
        return actor;
    }

    /** Raised when the configured role is not authorized for an action. */
    public static final class AccessDeniedException extends SecurityException {
        public AccessDeniedException(String message) {
            super(message);
        }
    }
}
