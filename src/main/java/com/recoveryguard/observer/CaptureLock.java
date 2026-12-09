package com.recoveryguard.observer;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Prevents two processes from recovering or writing investigations in the same
 * SQLite evidence database at the same time.
 */
final class CaptureLock implements AutoCloseable {
    private final FileChannel channel;
    private final FileLock lock;

    private CaptureLock(FileChannel channel, FileLock lock) {
        this.channel = channel;
        this.lock = lock;
    }

    static CaptureLock acquire(Path databasePath) {
        try {
            Path absoluteDatabase = databasePath.toAbsolutePath().normalize();
            Path databaseParent = absoluteDatabase.getParent();
            if (databaseParent == null) {
                throw new IllegalArgumentException("Evidence database must have a parent directory");
            }
            java.nio.file.Files.createDirectories(databaseParent);
            // Resolve parent-directory aliases even when the database does not exist yet.
            Path canonicalParent = databaseParent.toRealPath();
            Path canonicalDatabase = canonicalParent.resolve(absoluteDatabase.getFileName());
            if (java.nio.file.Files.exists(canonicalDatabase)) {
                canonicalDatabase = canonicalDatabase.toRealPath();
            }
            Path lockPath = canonicalDatabase.resolveSibling(
                    canonicalDatabase.getFileName().toString() + ".capture.lock");
            FileChannel channel = FileChannel.open(lockPath,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            try {
                FileLock lock = channel.tryLock();
                if (lock == null) {
                    channel.close();
                    throw new IllegalStateException(
                            "Another RecoveryGuard capture is active for this evidence database");
                }
                return new CaptureLock(channel, lock);
            } catch (OverlappingFileLockException exception) {
                channel.close();
                throw new IllegalStateException(
                        "Another RecoveryGuard capture is active for this evidence database", exception);
            } catch (IOException exception) {
                channel.close();
                throw exception;
            } catch (RuntimeException exception) {
                channel.close();
                throw exception;
            }
        } catch (IOException exception) {
            throw new IllegalStateException("Could not acquire the evidence database capture lock", exception);
        }
    }

    @Override
    public void close() {
        IOException failure = null;
        try {
            if (lock.isValid()) lock.release();
        } catch (IOException exception) {
            failure = exception;
        } finally {
            try {
                channel.close();
            } catch (IOException exception) {
                if (failure == null) failure = exception;
                else failure.addSuppressed(exception);
            }
        }
        if (failure != null) {
            throw new IllegalStateException("Could not release the evidence database capture lock", failure);
        }
    }
}
