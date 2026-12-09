package com.recoveryguard.observer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static org.junit.jupiter.api.Assertions.*;

class CaptureLockTest {
    @TempDir
    Path tempDir;

    @Test
    void databaseSymlinkUsesTheTargetDatabaseLock() throws Exception {
        Path target = tempDir.resolve("evidence.db");
        Path alias = tempDir.resolve("current.db");
        Files.createFile(target);
        try {
            Files.createSymbolicLink(alias, target.getFileName());
        } catch (UnsupportedOperationException | java.io.IOException | SecurityException exception) {
            assumeTrue(false, "Symbolic links are not supported by this test environment");
        }

        try (CaptureLock ignored = CaptureLock.acquire(target)) {
            assertThrows(IllegalStateException.class, () -> CaptureLock.acquire(alias));
        }
    }

    @Test
    void parentDirectorySymlinkUsesTheSameDatabaseLock() throws Exception {
        Path realDirectory = Files.createDirectory(tempDir.resolve("real"));
        Path aliasDirectory = tempDir.resolve("alias");
        try {
            Files.createSymbolicLink(aliasDirectory, realDirectory);
        } catch (UnsupportedOperationException | java.io.IOException | SecurityException exception) {
            assumeTrue(false, "Symbolic links are not supported by this test environment");
        }

        try (CaptureLock ignored = CaptureLock.acquire(realDirectory.resolve("evidence.db"))) {
            assertThrows(IllegalStateException.class,
                    () -> CaptureLock.acquire(aliasDirectory.resolve("evidence.db")));
        }
    }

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
