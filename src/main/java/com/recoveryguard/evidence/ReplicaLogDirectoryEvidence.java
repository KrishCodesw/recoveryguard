package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Immutable evidence returned by Kafka Admin.describeLogDirs.
 *
 * <p>Offline log directories are represented by an error on an individual
 * {@link LogDirectory}. Broker-level failures are recorded on the broker entry
 * and produce an overall {@link CollectionStatus#PARTIAL} or
 * {@link CollectionStatus#ERROR} status rather than an empty healthy map.
 * Replica offset lag is only meaningful relative to the leader; null values
 * remain unknown.</p>
 */
public record ReplicaLogDirectoryEvidence(
        Instant observedAt,
        CollectionStatus status,
        Map<Integer, BrokerLogDirectory> brokers,
        String detail
) {
    public enum CollectionStatus {
        COLLECTED,
        PARTIAL,
        UNSUPPORTED,
        UNAVAILABLE,
        ERROR
    }

    public record BrokerLogDirectory(
            int brokerId,
            Status status,
            Map<String, LogDirectory> logDirectories,
            String detail
    ) {
        public enum Status {
            COLLECTED,
            FAILED,
            UNAVAILABLE,
            UNSUPPORTED
        }

        public BrokerLogDirectory {
            if (brokerId < 0) {
                throw new IllegalArgumentException("brokerId cannot be negative");
            }
            Objects.requireNonNull(status, "status is required");
            if (detail != null && detail.isBlank()) {
                throw new IllegalArgumentException("detail cannot be blank");
            }
            if (status == Status.COLLECTED) {
                Objects.requireNonNull(logDirectories, "collected log-directory evidence requires logDirectories");
                if (detail != null) {
                    throw new IllegalArgumentException("collected broker log directories cannot have a detail");
                }
                TreeMap<String, LogDirectory> sorted = new TreeMap<>();
                for (Map.Entry<String, LogDirectory> entry : logDirectories.entrySet()) {
                    if (entry.getKey() == null || entry.getKey().isBlank() || entry.getValue() == null) {
                        throw new IllegalArgumentException(
                                "logDirectories cannot contain null or blank entries");
                    }
                    sorted.put(entry.getKey(), entry.getValue());
                }
                logDirectories = Collections.unmodifiableMap(sorted);
            } else {
                if (detail == null) {
                    throw new IllegalArgumentException("non-collected broker log directories require a detail");
                }
                if (logDirectories != null) {
                    throw new IllegalArgumentException(
                            "non-collected broker log directories cannot contain directory values");
                }
            }
        }

        public static BrokerLogDirectory collected(int brokerId, Map<String, LogDirectory> directories) {
            return new BrokerLogDirectory(brokerId, Status.COLLECTED, directories, null);
        }

        public static BrokerLogDirectory failed(int brokerId, Status status, String detail) {
            if (status == Status.COLLECTED) {
                throw new IllegalArgumentException("failed broker status is required");
            }
            return new BrokerLogDirectory(brokerId, status, null, detail);
        }
    }

    /**
     * One log directory reported for a broker. A non-null error means Kafka
     * reported the directory as offline, cordoned, or otherwise unavailable.
     */
    public record LogDirectory(
            String path,
            boolean offline,
            String error,
            Map<PartitionRef, ReplicaLogState> replicas,
            Long totalBytes,
            Long usableBytes
    ) {
        public LogDirectory {
            if (path == null || path.isBlank()) {
                throw new IllegalArgumentException("log directory path is required");
            }
            if (error != null && error.isBlank()) {
                throw new IllegalArgumentException("error cannot be blank");
            }
            Objects.requireNonNull(replicas, "replicas are required");
            if (replicas.entrySet().stream().anyMatch(
                    entry -> entry.getKey() == null || entry.getValue() == null)) {
                throw new IllegalArgumentException("replicas cannot contain null entries");
            }
            TreeMap<PartitionRef, ReplicaLogState> sorted = new TreeMap<>(
                    java.util.Comparator.comparing(PartitionRef::topic)
                            .thenComparingInt(PartitionRef::partition));
            sorted.putAll(replicas);
            replicas = Collections.unmodifiableMap(sorted);
            if (totalBytes != null && totalBytes < 0) {
                throw new IllegalArgumentException("totalBytes cannot be negative");
            }
            if (usableBytes != null && usableBytes < 0) {
                throw new IllegalArgumentException("usableBytes cannot be negative");
            }
        }
    }

    /** Replica size and offset lag relative to the partition leader. */
    public record ReplicaLogState(long sizeBytes, Long offsetLag, boolean future) {
        public ReplicaLogState {
            if (sizeBytes < 0) {
                throw new IllegalArgumentException("sizeBytes cannot be negative");
            }
            if (offsetLag != null && offsetLag < 0) {
                throw new IllegalArgumentException("offsetLag cannot be negative");
            }
        }
    }

    public ReplicaLogDirectoryEvidence {
        Objects.requireNonNull(observedAt, "observedAt is required");
        Objects.requireNonNull(status, "status is required");
        if (detail != null && detail.isBlank()) {
            throw new IllegalArgumentException("detail cannot be blank");
        }
        if (status == CollectionStatus.UNSUPPORTED
                || status == CollectionStatus.UNAVAILABLE
                || status == CollectionStatus.ERROR) {
            if (detail == null) {
                throw new IllegalArgumentException("non-collected log-directory evidence requires a detail");
            }
            if (brokers != null && !brokers.isEmpty()) {
                throw new IllegalArgumentException(
                        "non-collected log-directory evidence cannot contain broker values");
            }
        }
        if (status == CollectionStatus.COLLECTED || status == CollectionStatus.PARTIAL) {
            if (brokers == null) {
                throw new IllegalArgumentException("collected log-directory evidence requires brokers");
            }
            if (brokers.isEmpty()) {
                throw new IllegalArgumentException("collected log-directory evidence requires at least one broker");
            }
            TreeMap<Integer, BrokerLogDirectory> sorted = new TreeMap<>();
            for (Map.Entry<Integer, BrokerLogDirectory> entry : brokers.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null
                        || !entry.getKey().equals(entry.getValue().brokerId())) {
                    throw new IllegalArgumentException("broker map keys must match broker IDs");
                }
                sorted.put(entry.getKey(), entry.getValue());
            }
            brokers = Collections.unmodifiableMap(sorted);
            long failedBrokers = brokers.values().stream()
                    .filter(broker -> broker.status() != BrokerLogDirectory.Status.COLLECTED)
                    .count();
            long offlineDirectories = brokers.values().stream()
                    .filter(broker -> broker.status() == BrokerLogDirectory.Status.COLLECTED)
                    .flatMap(broker -> broker.logDirectories().values().stream())
                    .filter(LogDirectory::offline)
                    .count();
            if (status == CollectionStatus.COLLECTED
                    && (failedBrokers > 0 || offlineDirectories > 0)) {
                throw new IllegalArgumentException(
                        "partial log-directory evidence must include failed brokers or offline directories");
            }
            if (status == CollectionStatus.PARTIAL && failedBrokers == 0 && offlineDirectories == 0) {
                throw new IllegalArgumentException(
                        "partial log-directory evidence requires a failed broker or offline directory");
            }
            if (status == CollectionStatus.COLLECTED && detail != null) {
                throw new IllegalArgumentException("collected log-directory evidence cannot have a detail");
            }
        } else if (brokers != null) {
            throw new IllegalArgumentException("non-collected log-directory evidence cannot contain brokers");
        }
    }

    public static ReplicaLogDirectoryEvidence collected(
            Instant observedAt, Map<Integer, BrokerLogDirectory> brokers) {
        return new ReplicaLogDirectoryEvidence(observedAt, CollectionStatus.COLLECTED, brokers, null);
    }

    public static ReplicaLogDirectoryEvidence partial(
            Instant observedAt, Map<Integer, BrokerLogDirectory> brokers, String detail) {
        return new ReplicaLogDirectoryEvidence(observedAt, CollectionStatus.PARTIAL, brokers, detail);
    }

    public static ReplicaLogDirectoryEvidence unsupported(Instant observedAt, String detail) {
        return new ReplicaLogDirectoryEvidence(observedAt, CollectionStatus.UNSUPPORTED, null, detail);
    }

    public static ReplicaLogDirectoryEvidence unavailable(Instant observedAt, String detail) {
        return new ReplicaLogDirectoryEvidence(observedAt, CollectionStatus.UNAVAILABLE, null, detail);
    }

    public static ReplicaLogDirectoryEvidence error(Instant observedAt, String detail) {
        return new ReplicaLogDirectoryEvidence(observedAt, CollectionStatus.ERROR, null, detail);
    }
}
