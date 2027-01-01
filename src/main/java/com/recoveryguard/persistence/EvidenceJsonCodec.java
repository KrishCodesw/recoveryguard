package com.recoveryguard.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.QuorumReplicaEvidence;
import com.recoveryguard.evidence.KafkaFeatureVersionSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ReassignmentEvidence;
import com.recoveryguard.evidence.ReplicaLogDirectoryEvidence;
import com.recoveryguard.evidence.RecoveryEvent;
import com.recoveryguard.evidence.RecoveryTimelineEntry;
import com.recoveryguard.evidence.RecoverySignal;
import com.recoveryguard.evidence.TimelineEntryType;
import com.recoveryguard.evidence.TimelineOrderingConfidence;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Produces stable JSON payloads for evidence hashing and storage. */
final class EvidenceJsonCodec {
    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .findAndRegisterModules();

    String encodePollAttempt(ObservationPollAttempt attempt) {
        return write(attempt);
    }

    ObservationPollAttempt decodePollAttempt(String json) {
        return read(json, ObservationPollAttempt.class);
    }

    String encodeSnapshot(ClusterMetadataSnapshot snapshot) {
        List<PartitionPayload> partitions = snapshot.partitions().entrySet().stream()
                .sorted(Map.Entry.comparingByKey(
                        Comparator.comparing(PartitionRef::topic)
                                .thenComparingInt(PartitionRef::partition)))
                .map(entry -> new PartitionPayload(
                        entry.getKey().topic(),
                        entry.getKey().partition(),
                        entry.getValue().leaderId(),
                        entry.getValue().replicaIds().stream().sorted().toList(),
                        entry.getValue().isrIds().stream().sorted().toList(),
                        entry.getValue().eligibleLeaderReplicaIds().stream().sorted().toList(),
                        entry.getValue().lastKnownEligibleLeaderReplicaIds().stream().sorted().toList()))
                .toList();
        List<BrokerRackPayload> brokerRacks = snapshot.brokerRacks().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> new BrokerRackPayload(entry.getKey(), entry.getValue()))
                .toList();
        FeatureMetadataEvidence featureEvidence = snapshot.featureMetadataEvidence();
        Map<String, FeaturePayload> featurePayloads = featureEvidence.features().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .collect(Collectors.toMap(Map.Entry::getKey,
                        entry -> new FeaturePayload(
                                entry.getValue().supportedMinVersion(),
                                entry.getValue().supportedMaxVersion(),
                                entry.getValue().finalizedMinVersionLevel(),
                                entry.getValue().finalizedMaxVersionLevel()),
                        (left, right) -> left, java.util.LinkedHashMap::new));
        FeatureMetadataPayload featureMetadata = new FeatureMetadataPayload(
                featureEvidence.observedAt(), featureEvidence.sourceNodeId(),
                featureEvidence.status().name(), featurePayloads,
                featureEvidence.finalizedFeaturesEpoch(), featureEvidence.error());
        MetadataQuorumEvidence quorumEvidence = snapshot.metadataQuorumEvidence();
        QuorumMetadataPayload quorumMetadata = new QuorumMetadataPayload(
                quorumEvidence.observedAt(), quorumEvidence.status().name(),
                quorumEvidence.leaderId(), quorumEvidence.leaderEpoch(), quorumEvidence.highWatermark(),
                quorumEvidence.voters() == null ? null
                        : quorumEvidence.voters().stream().map(EvidenceJsonCodec::quorumReplicaPayload).toList(),
                quorumEvidence.observers() == null ? null
                        : quorumEvidence.observers().stream().map(EvidenceJsonCodec::quorumReplicaPayload).toList(),
                quorumEvidence.detail());
        ReassignmentEvidence reassignmentEvidence = snapshot.reassignmentEvidence();
        ReassignmentMetadataPayload reassignmentMetadata = new ReassignmentMetadataPayload(
                reassignmentEvidence.observedAt(), reassignmentEvidence.status().name(),
                reassignmentEvidence.reassignments() == null ? null
                        : reassignmentEvidence.reassignments().entrySet().stream()
                                .sorted(Map.Entry.comparingByKey(Comparator.comparing(PartitionRef::topic)
                                        .thenComparingInt(PartitionRef::partition)))
                                .map(entry -> new ReassignmentPayload(
                                        entry.getKey().topic(), entry.getKey().partition(),
                                        entry.getValue().replicas().stream().sorted().toList(),
                                        entry.getValue().addingReplicas().stream().sorted().toList(),
                                        entry.getValue().removingReplicas().stream().sorted().toList()))
                                .toList(),
                reassignmentEvidence.detail());
        ReplicaLogDirectoryEvidence logEvidence = snapshot.logDirectoryEvidence();
        LogDirectoryMetadataPayload logDirectoryMetadata = new LogDirectoryMetadataPayload(
                logEvidence.observedAt(), logEvidence.status().name(),
                logEvidence.brokers() == null ? null
                        : logEvidence.brokers().values().stream()
                                .sorted(java.util.Comparator.comparingInt(
                                        ReplicaLogDirectoryEvidence.BrokerLogDirectory::brokerId))
                                .map(broker -> new BrokerLogDirectoryPayload(
                                        broker.brokerId(), broker.status().name(),
                                        broker.logDirectories() == null ? null
                                                : broker.logDirectories().entrySet().stream()
                                                        .map(directory -> new LogDirectoryPayload(
                                                                directory.getKey(),
                                                                directory.getValue().offline(),
                                                                directory.getValue().error(),
                                                                directory.getValue().replicas().entrySet()
                                                                        .stream()
                                                                        .sorted(Map.Entry.comparingByKey(
                                                                                Comparator.comparing(PartitionRef::topic)
                                                                                        .thenComparingInt(PartitionRef::partition)))
                                                                        .map(replica -> new ReplicaLogPayload(
                                                                                replica.getKey().topic(),
                                                                                replica.getKey().partition(),
                                                                                replica.getValue().sizeBytes(),
                                                                                replica.getValue().offsetLag(),
                                                                                replica.getValue().future()))
                                                                        .toList(),
                                                                directory.getValue().totalBytes(),
                                                                directory.getValue().usableBytes()))
                                                        .toList(),
                                        broker.detail()))
                                .toList(),
                logEvidence.detail());
        return write(new SnapshotPayload(
                snapshot.clusterId(), snapshot.observedAt(),
                snapshot.brokerIds().stream().sorted().toList(), partitions,
                brokerRacks, featureMetadata, quorumMetadata,
                reassignmentMetadata, logDirectoryMetadata));
    }

    String encodeTimelineEntry(RecoveryTimelineEntry entry) {
        EventPayload event = entry.event() == null ? null : EventPayload.from(entry.event());
        return write(new TimelinePayload(
                entry.sequence(), entry.observationIndex(), entry.observedAt(),
                entry.occurredAt(), entry.type().name(), entry.orderingConfidence().name(), event));
    }

    ClusterMetadataSnapshot decodeSnapshot(String json) {
        SnapshotPayload payload = read(json, SnapshotPayload.class);
        Map<PartitionRef, PartitionMetadataSnapshot> partitions = payload.partitions().stream()
                .collect(Collectors.toMap(
                        item -> new PartitionRef(item.topic(), item.partition()),
                        item -> new PartitionMetadataSnapshot(
                                item.leaderId(),
                                safeSet(item.replicaIds()),
                                safeSet(item.isrIds()),
                                safeSet(item.eligibleLeaderReplicaIds()),
                                safeSet(item.lastKnownEligibleLeaderReplicaIds()))));
        Map<Integer, String> brokerRacks = payload.brokerRacks() == null
                ? Map.of()
                : payload.brokerRacks().stream().collect(Collectors.toMap(
                        BrokerRackPayload::brokerId, BrokerRackPayload::rack));
        FeatureMetadataEvidence featureEvidence;
        if (payload.featureMetadata() == null) {
            featureEvidence = FeatureMetadataEvidence.unavailable(
                    payload.observedAt(), "Feature metadata was not recorded in this snapshot");
        } else {
            FeatureMetadataPayload featurePayload = payload.featureMetadata();
            Map<String, KafkaFeatureVersionSnapshot> features = featurePayload.features() == null
                    ? Map.of()
                    : featurePayload.features().entrySet().stream().collect(Collectors.toMap(
                            Map.Entry::getKey,
                            entry -> new KafkaFeatureVersionSnapshot(
                                    entry.getValue().supportedMinVersion(),
                                    entry.getValue().supportedMaxVersion(),
                                    entry.getValue().finalizedMinVersionLevel(),
                                    entry.getValue().finalizedMaxVersionLevel())));
            featureEvidence = new FeatureMetadataEvidence(
                    featurePayload.observedAt(), featurePayload.sourceNodeId(),
                    FeatureMetadataEvidence.CollectionStatus.valueOf(featurePayload.status()),
                    features, featurePayload.finalizedFeaturesEpoch(), featurePayload.error());
        }
        MetadataQuorumEvidence quorumEvidence;
        if (payload.quorumMetadata() == null) {
            quorumEvidence = MetadataQuorumEvidence.unavailable(
                    payload.observedAt(), "Metadata quorum evidence was not recorded in this snapshot");
        } else {
            QuorumMetadataPayload quorumPayload = payload.quorumMetadata();
            List<QuorumReplicaEvidence> voters = quorumPayload.voters() == null ? null
                    : quorumPayload.voters().stream().map(EvidenceJsonCodec::quorumReplicaEvidence).toList();
            List<QuorumReplicaEvidence> observers = quorumPayload.observers() == null ? null
                    : quorumPayload.observers().stream().map(EvidenceJsonCodec::quorumReplicaEvidence).toList();
            MetadataQuorumEvidence.CollectionStatus status =
                    MetadataQuorumEvidence.CollectionStatus.valueOf(quorumPayload.status());
            quorumEvidence = new MetadataQuorumEvidence(
                    quorumPayload.observedAt(), status, quorumPayload.leaderId(),
                    quorumPayload.leaderEpoch(), quorumPayload.highWatermark(),
                    voters, observers, quorumPayload.detail());
        }
        ReassignmentEvidence reassignmentEvidence;
        if (payload.reassignmentMetadata() == null) {
            reassignmentEvidence = ReassignmentEvidence.unavailable(payload.observedAt(),
                    "Partition reassignment evidence was not recorded in this snapshot");
        } else {
            ReassignmentMetadataPayload reassignmentPayload = payload.reassignmentMetadata();
            ReassignmentEvidence.CollectionStatus status =
                    ReassignmentEvidence.CollectionStatus.valueOf(reassignmentPayload.status());
            Map<PartitionRef, ReassignmentEvidence.ReplicaReassignment> reassignments =
                    reassignmentPayload.reassignments() == null ? null
                            : reassignmentPayload.reassignments().stream().collect(Collectors.toMap(
                                    item -> new PartitionRef(item.topic(), item.partition()),
                                    item -> new ReassignmentEvidence.ReplicaReassignment(
                                            safeSet(item.replicas()),
                                            safeSet(item.addingReplicas()),
                                            safeSet(item.removingReplicas())),
                                    (left, right) -> left, java.util.LinkedHashMap::new));
            reassignmentEvidence = new ReassignmentEvidence(
                    reassignmentPayload.observedAt(), status, reassignments,
                    reassignmentPayload.detail());
        }
        ReplicaLogDirectoryEvidence logDirectoryEvidence;
        if (payload.logDirectoryMetadata() == null) {
            logDirectoryEvidence = ReplicaLogDirectoryEvidence.unavailable(payload.observedAt(),
                    "Log-directory evidence was not recorded in this snapshot");
        } else {
            LogDirectoryMetadataPayload logPayload = payload.logDirectoryMetadata();
            ReplicaLogDirectoryEvidence.CollectionStatus status =
                    ReplicaLogDirectoryEvidence.CollectionStatus.valueOf(logPayload.status());
            Map<Integer, ReplicaLogDirectoryEvidence.BrokerLogDirectory> brokers =
                    logPayload.brokers() == null ? null
                            : logPayload.brokers().stream().collect(Collectors.toMap(
                                    BrokerLogDirectoryPayload::brokerId,
                                    broker -> new ReplicaLogDirectoryEvidence.BrokerLogDirectory(
                                            broker.brokerId(),
                                            ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status
                                                    .valueOf(broker.status()),
                                            broker.logDirectories() == null ? null
                                                    : broker.logDirectories().stream().collect(Collectors.toMap(
                                                            LogDirectoryPayload::path,
                                                            directory -> new ReplicaLogDirectoryEvidence.LogDirectory(
                                                                    directory.path(), directory.offline(),
                                                                    directory.error(),
                                                                    directory.replicas() == null ? Map.of()
                                                                            : directory.replicas().stream().collect(
                                                                            Collectors.toMap(
                                                                                    replica -> new PartitionRef(
                                                                                            replica.topic(),
                                                                                            replica.partition()),
                                                                                    replica -> new ReplicaLogDirectoryEvidence.ReplicaLogState(
                                                                                            replica.sizeBytes(),
                                                                                            replica.offsetLag(),
                                                                                            replica.future()),
                                                                                    (left, right) -> left)),
                                                                    directory.totalBytes(),
                                                                    directory.usableBytes()),
                                                            (left, right) -> left,
                                                            java.util.LinkedHashMap::new)),
                                            broker.detail()),
                                    (left, right) -> left, java.util.LinkedHashMap::new));
            logDirectoryEvidence = new ReplicaLogDirectoryEvidence(
                    logPayload.observedAt(), status, brokers, logPayload.detail());
        }
        return new ClusterMetadataSnapshot(payload.clusterId(), payload.observedAt(),
                Set.copyOf(payload.brokerIds()), partitions, brokerRacks, featureEvidence, quorumEvidence,
                reassignmentEvidence, logDirectoryEvidence);
    }

    RecoveryTimelineEntry decodeTimelineEntry(String json) {
        TimelinePayload payload = read(json, TimelinePayload.class);
        RecoveryEvent event = payload.event() == null ? null : new RecoveryEvent(
                payload.event().eventId(), payload.event().clusterId(), payload.event().observedAt(),
                RecoverySignal.valueOf(payload.event().signal()),
                Set.copyOf(payload.event().affectedPartitions()),
                Set.copyOf(payload.event().affectedBrokerIds()));
        ClusterMetadataSnapshot snapshot = null;
        if (payload.type().equals(TimelineEntryType.SNAPSHOT.name())) {
            throw new PersistenceException(
                    "Snapshot timeline entries must be joined with their stored observation");
        }
        return new RecoveryTimelineEntry(
                payload.sequence(), payload.observationIndex(), payload.observedAt(),
                payload.occurredAt(), TimelineEntryType.valueOf(payload.type()),
                TimelineOrderingConfidence.valueOf(payload.orderingConfidence()), snapshot, event);
    }

    RecoveryTimelineEntry decodeSnapshotTimelineEntry(String json, ClusterMetadataSnapshot snapshot) {
        TimelinePayload payload = read(json, TimelinePayload.class);
        return new RecoveryTimelineEntry(
                payload.sequence(), payload.observationIndex(), payload.observedAt(),
                payload.occurredAt(), TimelineEntryType.valueOf(payload.type()),
                TimelineOrderingConfidence.valueOf(payload.orderingConfidence()), snapshot, null);
    }

    private static QuorumReplicaPayload quorumReplicaPayload(QuorumReplicaEvidence replica) {
        return new QuorumReplicaPayload(replica.replicaId(), replica.directoryId(),
                replica.logEndOffset(), replica.lagBehindLeader(),
                replica.lastFetchTimestamp(), replica.lastCaughtUpTimestamp());
    }

    private static QuorumReplicaEvidence quorumReplicaEvidence(QuorumReplicaPayload replica) {
        return new QuorumReplicaEvidence(replica.replicaId(), replica.directoryId(),
                replica.logEndOffset(), replica.lagBehindLeader(),
                replica.lastFetchTimestamp(), replica.lastCaughtUpTimestamp());
    }

    private static <T> Set<T> safeSet(List<T> values) {
        return values == null ? Set.of() : Set.copyOf(values);
    }

    private String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException exception) {
            throw new PersistenceException("Could not serialize evidence", exception);
        }
    }

    private <T> T read(String json, Class<T> type) {
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException exception) {
            throw new PersistenceException("Could not prepare evidence payload", exception);
        }
    }

    record SnapshotPayload(
            String clusterId,
            Instant observedAt,
            List<Integer> brokerIds,
            List<PartitionPayload> partitions,
            List<BrokerRackPayload> brokerRacks,
            FeatureMetadataPayload featureMetadata,
            QuorumMetadataPayload quorumMetadata,
            ReassignmentMetadataPayload reassignmentMetadata,
            LogDirectoryMetadataPayload logDirectoryMetadata
    ) {}

    record PartitionPayload(
            String topic,
            int partition,
            Integer leaderId,
            List<Integer> replicaIds,
            List<Integer> isrIds,
            List<Integer> eligibleLeaderReplicaIds,
            List<Integer> lastKnownEligibleLeaderReplicaIds
    ) {}

    record BrokerRackPayload(int brokerId, String rack) {}

    record FeatureMetadataPayload(
            Instant observedAt,
            Integer sourceNodeId,
            String status,
            Map<String, FeaturePayload> features,
            Long finalizedFeaturesEpoch,
            String error
    ) {}

    record FeaturePayload(
            Short supportedMinVersion,
            Short supportedMaxVersion,
            Short finalizedMinVersionLevel,
            Short finalizedMaxVersionLevel
    ) {}

    record QuorumMetadataPayload(
            Instant observedAt,
            String status,
            Integer leaderId,
            Long leaderEpoch,
            Long highWatermark,
            List<QuorumReplicaPayload> voters,
            List<QuorumReplicaPayload> observers,
            String detail
    ) {}

    record QuorumReplicaPayload(
            int replicaId,
            String directoryId,
            Long logEndOffset,
            Long lagBehindLeader,
            Long lastFetchTimestamp,
            Long lastCaughtUpTimestamp
    ) {}

    record ReassignmentMetadataPayload(
            Instant observedAt,
            String status,
            List<ReassignmentPayload> reassignments,
            String detail
    ) {}

    record ReassignmentPayload(
            String topic,
            int partition,
            List<Integer> replicas,
            List<Integer> addingReplicas,
            List<Integer> removingReplicas
    ) {}

    record LogDirectoryMetadataPayload(
            Instant observedAt,
            String status,
            List<BrokerLogDirectoryPayload> brokers,
            String detail
    ) {}

    record BrokerLogDirectoryPayload(
            int brokerId,
            String status,
            List<LogDirectoryPayload> logDirectories,
            String detail
    ) {}

    record LogDirectoryPayload(
            String path,
            boolean offline,
            String error,
            List<ReplicaLogPayload> replicas,
            Long totalBytes,
            Long usableBytes
    ) {}

    record ReplicaLogPayload(
            String topic,
            int partition,
            long sizeBytes,
            Long offsetLag,
            boolean future
    ) {}

    record EventPayload(
            UUID eventId,
            String clusterId,
            Instant observedAt,
            String signal,
            List<PartitionRef> affectedPartitions,
            List<Integer> affectedBrokerIds
    ) {
        static EventPayload from(RecoveryEvent event) {
            return new EventPayload(
                    event.eventId(), event.clusterId(), event.observedAt(),
                    event.signal().name(),
                    event.affectedPartitions().stream()
                            .sorted(Comparator.comparing(PartitionRef::topic)
                                    .thenComparingInt(PartitionRef::partition))
                            .toList(),
                    event.affectedBrokerIds().stream().sorted().toList());
        }
    }

    record TimelinePayload(
            long sequence,
            int observationIndex,
            Instant observedAt,
            Instant occurredAt,
            String type,
            String orderingConfidence,
            EventPayload event
    ) {}
}
