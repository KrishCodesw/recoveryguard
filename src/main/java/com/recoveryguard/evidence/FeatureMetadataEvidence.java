package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Map;

/**
 * Result of a read-only Kafka DescribeFeatures request.
 *
 * <p>Supported ranges belong to the responding node. Kafka's automatic Admin API
 * selection does not expose that node ID, so sourceNodeId can be unknown.
 * Finalized ranges are cluster-wide. Missing ELR metadata is not treated as proof
 * that ELR is disabled.</p>
 */
public record FeatureMetadataEvidence(
        Instant observedAt,
        Integer sourceNodeId,
        CollectionStatus status,
        Map<String, KafkaFeatureVersionSnapshot> features,
        Long finalizedFeaturesEpoch,
        String error
) {
    public static final String ELR_FEATURE_NAME = "eligible.leader.replicas.version";

    public enum CollectionStatus {
        COLLECTED,
        UNAVAILABLE,
        ERROR
    }

    public enum ElrCapability {
        ENABLED,
        SUPPORTED_NOT_FINALIZED,
        NOT_REPORTED,
        UNAVAILABLE,
        COLLECTION_ERROR
    }

    public FeatureMetadataEvidence {
        if (observedAt == null || status == null || features == null) {
            throw new IllegalArgumentException("feature metadata timestamp, status, and features are required");
        }
        if (sourceNodeId != null && sourceNodeId < 0) {
            throw new IllegalArgumentException("sourceNodeId cannot be negative");
        }
        if (finalizedFeaturesEpoch != null && finalizedFeaturesEpoch < 0) {
            throw new IllegalArgumentException("finalizedFeaturesEpoch cannot be negative");
        }
        if (features.entrySet().stream().anyMatch(entry ->
                entry.getKey() == null || entry.getKey().isBlank() || entry.getValue() == null)) {
            throw new IllegalArgumentException("feature metadata cannot contain null or blank entries");
        }
        if (status == CollectionStatus.COLLECTED && error != null) {
            throw new IllegalArgumentException("collected feature metadata cannot contain an error");
        }
        if ((status == CollectionStatus.UNAVAILABLE || status == CollectionStatus.ERROR)
                && (error == null || error.isBlank())) {
            throw new IllegalArgumentException("unavailable or failed feature metadata requires a reason");
        }
        if (status != CollectionStatus.COLLECTED && !features.isEmpty()) {
            throw new IllegalArgumentException("failed or unavailable feature metadata cannot contain feature values");
        }
        features = Map.copyOf(features);
    }

    public static FeatureMetadataEvidence unavailable(Instant observedAt, String reason) {
        return new FeatureMetadataEvidence(observedAt, null, CollectionStatus.UNAVAILABLE,
                Map.of(), null, reason);
    }

    public static FeatureMetadataEvidence error(
            Instant observedAt, int sourceNodeId, String reason) {
        return new FeatureMetadataEvidence(observedAt, sourceNodeId, CollectionStatus.ERROR,
                Map.of(), null, reason);
    }

    public static FeatureMetadataEvidence error(Instant observedAt, String reason) {
        return new FeatureMetadataEvidence(observedAt, null, CollectionStatus.ERROR,
                Map.of(), null, reason);
    }

    public ElrCapability elrCapability() {
        if (status == CollectionStatus.UNAVAILABLE) {
            return ElrCapability.UNAVAILABLE;
        }
        if (status == CollectionStatus.ERROR) {
            return ElrCapability.COLLECTION_ERROR;
        }
        KafkaFeatureVersionSnapshot elr = features.get(ELR_FEATURE_NAME);
        if (elr == null) {
            return ElrCapability.NOT_REPORTED;
        }
        if (elr.finalizedMaxVersionLevel() != null && elr.finalizedMaxVersionLevel() > 0) {
            return ElrCapability.ENABLED;
        }
        if (elr.supportedMaxVersion() != null && elr.supportedMaxVersion() > 0) {
            return ElrCapability.SUPPORTED_NOT_FINALIZED;
        }
        return ElrCapability.NOT_REPORTED;
    }
}
