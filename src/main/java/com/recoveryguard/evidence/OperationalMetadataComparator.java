package com.recoveryguard.evidence;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Deterministic comparison of reassignment and log-directory evidence between
 * two metadata snapshots.
 *
 * <p>Comparisons never infer a transition from observations with different or
 * unknown scope. If either snapshot has a non-collected source status, or the
 * broker set differs for log-directory evidence, no delta is produced for that
 * source and a limitation explains why.</p>
 */
public final class OperationalMetadataComparator {
    private OperationalMetadataComparator() { }

    public record ReassignmentDelta(
            PartitionRef partition,
            ReassignmentEvidence.ReplicaReassignment before,
            ReassignmentEvidence.ReplicaReassignment after
    ) { }

    public record LogDirectoryDelta(
            int brokerId,
            String path,
            ReplicaLogDirectoryEvidence.LogDirectory before,
            ReplicaLogDirectoryEvidence.LogDirectory after
    ) { }

    public record Result(
            boolean reassignmentComparable,
            boolean logDirectoryComparable,
            List<ReassignmentDelta> reassignmentDeltas,
            List<LogDirectoryDelta> logDirectoryDeltas,
            List<String> limitations
    ) {
        public Result {
            reassignmentDeltas = List.copyOf(reassignmentDeltas);
            logDirectoryDeltas = List.copyOf(logDirectoryDeltas);
            limitations = List.copyOf(limitations);
        }

        public boolean hasChanges() {
            return !reassignmentDeltas.isEmpty() || !logDirectoryDeltas.isEmpty();
        }
    }

    public static Result compare(ClusterMetadataSnapshot before, ClusterMetadataSnapshot after) {
        Objects.requireNonNull(before, "before snapshot is required");
        Objects.requireNonNull(after, "after snapshot is required");
        List<String> limitations = new ArrayList<>();
        boolean sameCluster = before.clusterId().equals(after.clusterId());
        if (!sameCluster) {
            limitations.add("Snapshots belong to different clusters; no operational metadata comparison.");
            return new Result(false, false, List.of(), List.of(), limitations);
        }
        if (after.observedAt().isBefore(before.observedAt())) {
            limitations.add("Snapshot order is reversed; no operational metadata comparison.");
            return new Result(false, false, List.of(), List.of(), limitations);
        }

        ReassignmentEvidence beforeReassignments = before.reassignmentEvidence();
        ReassignmentEvidence afterReassignments = after.reassignmentEvidence();
        boolean reassignmentComparable = beforeReassignments.status() == ReassignmentEvidence.CollectionStatus.COLLECTED
                && afterReassignments.status() == ReassignmentEvidence.CollectionStatus.COLLECTED;
        List<ReassignmentDelta> reassignmentDeltas = new ArrayList<>();
        if (!reassignmentComparable) {
            limitations.add("Reassignment comparison skipped: before=" + beforeReassignments.status()
                    + ", after=" + afterReassignments.status() + ".");
        } else {
            Set<PartitionRef> partitions = new TreeSet<>(
                    java.util.Comparator.comparing(PartitionRef::topic)
                            .thenComparingInt(PartitionRef::partition));
            partitions.addAll(beforeReassignments.reassignments().keySet());
            partitions.addAll(afterReassignments.reassignments().keySet());
            for (PartitionRef partition : partitions) {
                ReassignmentEvidence.ReplicaReassignment prior =
                        beforeReassignments.reassignments().get(partition);
                ReassignmentEvidence.ReplicaReassignment current =
                        afterReassignments.reassignments().get(partition);
                if (!Objects.equals(prior, current)) {
                    reassignmentDeltas.add(new ReassignmentDelta(partition, prior, current));
                }
            }
        }

        ReplicaLogDirectoryEvidence beforeLogs = before.logDirectoryEvidence();
        ReplicaLogDirectoryEvidence afterLogs = after.logDirectoryEvidence();
        boolean logDirectoryComparable =
                (beforeLogs.status() == ReplicaLogDirectoryEvidence.CollectionStatus.COLLECTED
                        || beforeLogs.status() == ReplicaLogDirectoryEvidence.CollectionStatus.PARTIAL)
                && (afterLogs.status() == ReplicaLogDirectoryEvidence.CollectionStatus.COLLECTED
                        || afterLogs.status() == ReplicaLogDirectoryEvidence.CollectionStatus.PARTIAL)
                && beforeLogs.brokers() != null && afterLogs.brokers() != null
                && beforeLogs.brokers().keySet().equals(afterLogs.brokers().keySet());
        List<LogDirectoryDelta> logDirectoryDeltas = new ArrayList<>();
        if (!logDirectoryComparable) {
            limitations.add("Log-directory comparison skipped: before=" + beforeLogs.status()
                    + ", after=" + afterLogs.status()
                    + (beforeLogs.brokers() != null && afterLogs.brokers() != null
                    && !beforeLogs.brokers().keySet().equals(afterLogs.brokers().keySet())
                    ? ", broker scope changed." : "."));
        } else {
            for (Integer brokerId : new TreeSet<>(beforeLogs.brokers().keySet())) {
                ReplicaLogDirectoryEvidence.BrokerLogDirectory beforeBroker =
                        beforeLogs.brokers().get(brokerId);
                ReplicaLogDirectoryEvidence.BrokerLogDirectory afterBroker =
                        afterLogs.brokers().get(brokerId);
                if (beforeBroker.status() != ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED
                        || afterBroker.status() != ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED) {
                    limitations.add("Log-directory comparison skipped for broker " + brokerId
                            + ": before=" + beforeBroker.status() + ", after=" + afterBroker.status() + ".");
                    continue;
                }
                Set<String> paths = new TreeSet<>();
                paths.addAll(beforeBroker.logDirectories().keySet());
                paths.addAll(afterBroker.logDirectories().keySet());
                for (String path : paths) {
                    ReplicaLogDirectoryEvidence.LogDirectory prior =
                            beforeBroker.logDirectories().get(path);
                    ReplicaLogDirectoryEvidence.LogDirectory current =
                            afterBroker.logDirectories().get(path);
                    if (!Objects.equals(prior, current)) {
                        logDirectoryDeltas.add(new LogDirectoryDelta(brokerId, path, prior, current));
                    }
                }
            }
        }
        reassignmentDeltas.sort(java.util.Comparator.comparing(ReassignmentDelta::partition,
                java.util.Comparator.comparing(PartitionRef::topic)
                        .thenComparingInt(PartitionRef::partition)));
        logDirectoryDeltas.sort(java.util.Comparator.comparingInt(LogDirectoryDelta::brokerId)
                .thenComparing(LogDirectoryDelta::path));
        return new Result(reassignmentComparable, logDirectoryComparable,
                reassignmentDeltas, logDirectoryDeltas, limitations);
    }
}
