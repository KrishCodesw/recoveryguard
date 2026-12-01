package com.recoveryguard.engine;

import java.util.Objects;

/** Evidence bundle plus the hash of the exact source document that was loaded. */
public record LoadedRecordIntegrityEvidence(
        RecordIntegrityEvidence evidence,
        String documentSha256) {
    public LoadedRecordIntegrityEvidence {
        Objects.requireNonNull(evidence, "evidence must not be null");
        if (documentSha256 == null || !documentSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("documentSha256 must be a lowercase SHA-256 hash");
        }
    }
}
