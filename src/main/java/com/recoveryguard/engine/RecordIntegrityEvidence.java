package com.recoveryguard.engine;

import java.util.List;
import java.util.Objects;

/**
 * Independently collected record evidence for one Kafka workload run.
 *
 * <p>The acknowledgement source records producer outcomes. The readback source
 * records a complete post-recovery inventory. RecoveryGuard reads this bundle;
 * it does not consume Kafka records itself.</p>
 */
public record RecordIntegrityEvidence(
        int schemaVersion,
        String clusterId,
        String runId,
        ProducerAcknowledgementSource producerAcknowledgements,
        PostRecoveryReadbackSource postRecoveryReadback) {

    public RecordIntegrityEvidence {
        if (schemaVersion != 1) {
            throw new IllegalArgumentException("Unsupported record evidence schemaVersion: " + schemaVersion);
        }
        requireText(clusterId, "clusterId");
        requireText(runId, "runId");
        Objects.requireNonNull(producerAcknowledgements, "producerAcknowledgements must not be null");
        Objects.requireNonNull(postRecoveryReadback, "postRecoveryReadback must not be null");
    }

    public record ProducerAcknowledgementSource(
            String sourceId,
            boolean complete,
            List<ProducerRecordOutcome> outcomes) {
        public ProducerAcknowledgementSource {
            requireText(sourceId, "producerAcknowledgements.sourceId");
            outcomes = immutableList(outcomes, "producerAcknowledgements.outcomes");
        }
    }

    public record PostRecoveryReadbackSource(
            String sourceId,
            boolean complete,
            List<ObservedRecord> records) {
        public PostRecoveryReadbackSource {
            requireText(sourceId, "postRecoveryReadback.sourceId");
            records = immutableList(records, "postRecoveryReadback.records");
        }
    }

    public record ProducerRecordOutcome(
            String recordId,
            String payloadSha256,
            ProducerOutcome outcome,
            String topic,
            Integer partition,
            Long offset) {
        public ProducerRecordOutcome {
            requireText(recordId, "recordId");
            requireHash(payloadSha256, "payloadSha256");
            Objects.requireNonNull(outcome, "outcome must not be null");
            if (outcome == ProducerOutcome.ACKNOWLEDGED) {
                requireText(topic, "acknowledged record topic");
                if (partition == null || partition < 0 || offset == null || offset < 0) {
                    throw new IllegalArgumentException(
                            "ACKNOWLEDGED outcome requires a non-negative partition and offset");
                }
            } else if (partition != null && partition < 0 || offset != null && offset < 0) {
                throw new IllegalArgumentException("partition and offset cannot be negative");
            }
        }
    }

    public record ObservedRecord(
            String recordId,
            String payloadSha256,
            String topic,
            Integer partition,
            Long offset) {
        public ObservedRecord {
            requireText(recordId, "recordId");
            requireHash(payloadSha256, "payloadSha256");
            requireText(topic, "topic");
            if (partition == null || offset == null || partition < 0 || offset < 0) {
                throw new IllegalArgumentException(
                        "observed record requires a non-negative partition and offset");
            }
        }
    }

    public enum ProducerOutcome {
        ACKNOWLEDGED,
        UNKNOWN,
        NOT_ACKNOWLEDGED
    }

    private static <T> List<T> immutableList(List<T> values, String fieldName) {
        Objects.requireNonNull(values, fieldName + " must not be null");
        List<T> copy = List.copyOf(values);
        if (copy.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException(fieldName + " must not contain null values");
        }
        return copy;
    }

    private static void requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }

    private static void requireHash(String value, String fieldName) {
        if (value == null || !value.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException(fieldName + " must be a lowercase SHA-256 hash");
        }
    }
}
