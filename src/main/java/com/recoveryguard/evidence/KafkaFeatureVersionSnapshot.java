package com.recoveryguard.evidence;

/**
 * Version ranges reported by Kafka for one feature.
 *
 * <p>Supported versions describe the broker selected for the feature query.
 * Finalized versions describe the cluster-wide finalized feature range.</p>
 */
public record KafkaFeatureVersionSnapshot(
        Short supportedMinVersion,
        Short supportedMaxVersion,
        Short finalizedMinVersionLevel,
        Short finalizedMaxVersionLevel
) {
    public KafkaFeatureVersionSnapshot {
        requireRange(supportedMinVersion, supportedMaxVersion, (short) 0, "supported version");
        requireRange(finalizedMinVersionLevel, finalizedMaxVersionLevel, (short) 1, "finalized version level");
    }

    private static void requireRange(Short min, Short max, short minimum, String label) {
        if ((min == null) != (max == null)) {
            throw new IllegalArgumentException(label + " range must contain both bounds");
        }
        if (min != null && (min < minimum || max < minimum || max < min)) {
            throw new IllegalArgumentException(label + " range is invalid");
        }
    }
}
