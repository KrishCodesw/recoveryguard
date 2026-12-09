package com.recoveryguard.observer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class CaptureLockTest {
    @TempDir
    Path tempDir;

    @Test
    void rejectsConcurrentCaptureForSameEvidenceDatabase() {
        Path database = tempDir.resolve("evidence.db");
        try (CaptureLock ignored = CaptureLock.acquire(database)) {
            IllegalStateException exception = assertThrows(
                    IllegalStateException.class, () -> CaptureLock.acquire(database));
            assertTrue(exception.getMessage().contains("Another RecoveryGuard capture is active"));
        }
        assertDoesNotThrow(() -> {
            try (CaptureLock ignored = CaptureLock.acquire(database)) {
                assertNotNull(ignored);
            }
        });
    }
}
