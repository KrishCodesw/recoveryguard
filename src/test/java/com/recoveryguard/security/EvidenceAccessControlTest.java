package com.recoveryguard.security;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class EvidenceAccessControlTest {
    @Test
    void viewerCanReadButCannotMutateOrExport() {
        assertTrue(EvidenceAccessControl.permits(EvidenceAccessControl.Role.VIEWER,
                EvidenceAccessControl.Action.VIEW_INVESTIGATION));
        assertTrue(EvidenceAccessControl.permits(EvidenceAccessControl.Role.VIEWER,
                EvidenceAccessControl.Action.VIEW_AUDIT));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.VIEWER,
                EvidenceAccessControl.Action.EXPORT_EVIDENCE));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.VIEWER,
                EvidenceAccessControl.Action.DELETE_EVIDENCE));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.VIEWER,
                EvidenceAccessControl.Action.IMPORT_EVIDENCE));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.VIEWER,
                EvidenceAccessControl.Action.MANAGE_CONFIG));
    }

    @Test
    void operatorCanExportAndBackupButCannotDeleteImportOrManageConfig() {
        assertTrue(EvidenceAccessControl.permits(EvidenceAccessControl.Role.OPERATOR,
                EvidenceAccessControl.Action.EXPORT_EVIDENCE));
        assertTrue(EvidenceAccessControl.permits(EvidenceAccessControl.Role.OPERATOR,
                EvidenceAccessControl.Action.BACKUP_RESTORE));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.OPERATOR,
                EvidenceAccessControl.Action.DELETE_EVIDENCE));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.OPERATOR,
                EvidenceAccessControl.Action.IMPORT_EVIDENCE));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.OPERATOR,
                EvidenceAccessControl.Action.MANAGE_CONFIG));
    }

    @Test
    void adminCanPerformEveryDeclaredAction() {
        for (EvidenceAccessControl.Action action : EvidenceAccessControl.Action.values()) {
            assertTrue(EvidenceAccessControl.permits(EvidenceAccessControl.Role.ADMIN, action));
        }
    }

    @Test
    void requireFailsClosedForNullAndDeniedRoles() {
        assertThrows(EvidenceAccessControl.AccessDeniedException.class,
                () -> EvidenceAccessControl.require(EvidenceAccessControl.Role.VIEWER,
                        EvidenceAccessControl.Action.DELETE_EVIDENCE));
        assertThrows(EvidenceAccessControl.AccessDeniedException.class,
                () -> EvidenceAccessControl.require(null,
                        EvidenceAccessControl.Action.VIEW_INVESTIGATION));
        assertFalse(EvidenceAccessControl.permits(EvidenceAccessControl.Role.ADMIN, null));
        assertDoesNotThrow(() -> EvidenceAccessControl.require(
                EvidenceAccessControl.Role.OPERATOR, EvidenceAccessControl.Action.EXPORT_EVIDENCE));
    }
}
