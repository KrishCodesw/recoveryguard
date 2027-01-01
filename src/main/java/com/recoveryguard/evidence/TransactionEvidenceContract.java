package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Contract for externally supplied Kafka transaction evidence.
 *
 * <p>This is a defined evidence contract only. The read-only Admin API Observer
 * does not collect transaction state, does not read records, and does not join
 * consumer groups. The contract preserves explicit COMMITTED, ABORTED, PENDING,
 * and UNKNOWN states; it never converts PENDING or UNKNOWN into a terminal
 * outcome and never infers record integrity from metadata or transaction
 * markers. Independent verification (for example a separate transactional
 * workload plus a {@code read_committed} verifier) is required before any
 * data-integrity claim.</p>
 */
public record TransactionEvidenceContract(
        int schemaVersion,
        String clusterId,
        String workloadId,
        SourceKind sourceKind,
        String sourceId,
        List<TransactionObservation> observations,
        List<String> limitations) {

    public static final int SCHEMA_VERSION = 1;

    public enum State {
        COMMITTED,
        ABORTED,
        PENDING,
        UNKNOWN
    }

    public enum SourceKind {
        /** External Kafka transaction coordinator status/listing observation. */
        TRANSACTION_COORDINATOR_METADATA,
        /** Independent transactional workload plus read_committed record verifier. */
        INDEPENDENT_READ_COMMITTED_VERIFIER,
        /** Any other source; claims remain limited to what the source can prove. */
        OTHER_EXTERNAL
    }

    public record TransactionObservation(
            String transactionId,
            State state,
            String topic,
            Integer partition,
            Long producerId,
            Integer producerEpoch,
            Long firstOffset,
            Long lastOffset,
            Integer coordinatorBrokerId,
            Instant observedAt,
            String evidenceRef,
            String detail) {

        public TransactionObservation {
            requireText(transactionId, "transactionId");
            Objects.requireNonNull(state, "state is required");
            Objects.requireNonNull(observedAt, "observedAt is required");
            requireText(evidenceRef, "evidenceRef");
            if (topic != null && topic.isBlank()) {
                throw new IllegalArgumentException("topic cannot be blank when present");
            }
            if (partition != null && partition < 0) {
                throw new IllegalArgumentException("partition cannot be negative");
            }
            if ((topic == null) != (partition == null)) {
                throw new IllegalArgumentException("topic and partition must be provided together");
            }
            if (producerId != null && producerId < 0) {
                throw new IllegalArgumentException("producerId cannot be negative");
            }
            if (producerEpoch != null && producerEpoch < 0) {
                throw new IllegalArgumentException("producerEpoch cannot be negative");
            }
            if (firstOffset != null && firstOffset < 0) {
                throw new IllegalArgumentException("firstOffset cannot be negative");
            }
            if (lastOffset != null && lastOffset < 0) {
                throw new IllegalArgumentException("lastOffset cannot be negative");
            }
            if (firstOffset != null && lastOffset != null && lastOffset < firstOffset) {
                throw new IllegalArgumentException("lastOffset cannot precede firstOffset");
            }
            if (coordinatorBrokerId != null && coordinatorBrokerId < 0) {
                throw new IllegalArgumentException("coordinatorBrokerId cannot be negative");
            }
            if (detail != null && detail.isBlank()) {
                throw new IllegalArgumentException("detail cannot be blank when present");
            }
            if (state == State.COMMITTED || state == State.ABORTED) {
                if (topic == null || partition == null || lastOffset == null) {
                    throw new IllegalArgumentException(
                            "terminal transaction state requires topic, partition, and lastOffset");
                }
                if (detail != null && !detail.isBlank()) {
                    throw new IllegalArgumentException(
                            "terminal transaction state cannot carry an unresolved detail");
                }
            }
            if (state == State.PENDING || state == State.UNKNOWN) {
                if (lastOffset != null) {
                    throw new IllegalArgumentException(
                            "non-terminal transaction state cannot carry a terminal lastOffset");
                }
                if (detail == null || detail.isBlank()) {
                    throw new IllegalArgumentException(
                            "PENDING and UNKNOWN states require an explanatory detail");
                }
            }
        }
    }

    public TransactionEvidenceContract {
        if (schemaVersion != SCHEMA_VERSION) {
            throw new IllegalArgumentException(
                    "Unsupported transaction evidence contract schemaVersion: " + schemaVersion);
        }
        requireText(clusterId, "clusterId");
        requireText(workloadId, "workloadId");
        Objects.requireNonNull(sourceKind, "sourceKind is required");
        requireText(sourceId, "sourceId");
        Objects.requireNonNull(observations, "observations are required");
        observations = List.copyOf(observations);
        if (observations.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("observations cannot contain null entries");
        }
        if (observations.isEmpty()) {
            throw new IllegalArgumentException("at least one transaction observation is required");
        }
        if (limitations == null || limitations.isEmpty()
                || limitations.stream().anyMatch(value -> value == null || value.isBlank())) {
            throw new IllegalArgumentException("explicit limitations are required");
        }
        limitations = List.copyOf(limitations);
    }

    /** Counts observations without ever merging non-terminal states into terminal ones. */
    public Map<State, Long> stateCounts() {
        Map<State, Long> counts = new java.util.LinkedHashMap<>();
        for (State state : State.values()) {
            counts.put(state, observations.stream().filter(o -> o.state() == state).count());
        }
        return java.util.Collections.unmodifiableMap(counts);
    }

    /**
     * True only when an independent read_committed verifier supplied the evidence
     * and every observation is terminal. Coordinator metadata alone is not
     * sufficient to validate data integrity.
     */
    public boolean independentlyVerifiesDataIntegrity() {
        return sourceKind == SourceKind.INDEPENDENT_READ_COMMITTED_VERIFIER
                && observations.stream().allMatch(o ->
                        o.state() == State.COMMITTED || o.state() == State.ABORTED);
    }

    private static void requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }
}
