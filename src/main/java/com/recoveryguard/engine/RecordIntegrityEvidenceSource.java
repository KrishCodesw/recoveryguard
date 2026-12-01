package com.recoveryguard.engine;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Loads independently produced record-integrity evidence.
 *
 * Implementations must not obtain record data through the RecoveryGuard
 * Observer or mutate Kafka state.
 */
public interface RecordIntegrityEvidenceSource {
    LoadedRecordIntegrityEvidence load(Path source) throws IOException;
}
