package com.recoveryguard.evidence;

/** One KRaft metadata-log replica observation returned by DescribeMetadataQuorum. */
public record QuorumReplicaEvidence(
        int replicaId,
        String directoryId,
        Long logEndOffset,
        Long lagBehindLeader,
        Long lastFetchTimestamp,
        Long lastCaughtUpTimestamp
) {
    public QuorumReplicaEvidence {
        if (replicaId < 0) {
            throw new IllegalArgumentException("replicaId must be non-negative");
        }
        if (directoryId != null && directoryId.isBlank()) {
            throw new IllegalArgumentException("directoryId cannot be blank");
        }
        if (logEndOffset != null && logEndOffset < 0) {
            throw new IllegalArgumentException("logEndOffset cannot be negative");
        }
        if (lagBehindLeader != null && logEndOffset == null) {
            throw new IllegalArgumentException("replica lag requires a known log end offset");
        }
        if (lastFetchTimestamp != null && lastFetchTimestamp < 0) {
            throw new IllegalArgumentException("lastFetchTimestamp cannot be negative");
        }
        if (lastCaughtUpTimestamp != null && lastCaughtUpTimestamp < 0) {
            throw new IllegalArgumentException("lastCaughtUpTimestamp cannot be negative");
        }
    }
}
