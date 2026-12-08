package com.recoveryguard.observer;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.KafkaFeatureVersionSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationSourceResult;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.clients.admin.SupportedVersionRange;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Collects one bounded Kafka metadata snapshot through the Admin API.
 *
 * <p>This collector does not create consumers, read records, join groups,
 * commit offsets, or change Kafka state.</p>
 */
public final class KafkaMetadataSnapshotCollector {
    private static final int MIN_TIMEOUT_MS = 100;
    private static final int MAX_TIMEOUT_MS = 120_000;
    private static final Duration ADMIN_CLOSE_TIMEOUT = Duration.ofSeconds(5);

    /** Collects one poll and returns explicit success, partial, or failure evidence. */
    public PollCollectionResult collectWithEvidence(Properties clientProperties, int timeoutMs,
                                                     int attemptIndex)
            throws InterruptedException {
        Instant startedAt = Instant.now();
        try {
            ClusterMetadataSnapshot snapshot = collect(clientProperties, timeoutMs);
            FeatureMetadataEvidence feature = snapshot.featureMetadataEvidence();
            List<ObservationSourceResult> sources = new java.util.ArrayList<>(List.of(
                    new ObservationSourceResult("cluster", ObservationSourceResult.Status.COMPLETE,
                            "poll-attempt:" + attemptIndex + "/cluster", null),
                    new ObservationSourceResult("brokers", ObservationSourceResult.Status.COMPLETE,
                            "poll-attempt:" + attemptIndex + "/brokers", null),
                    new ObservationSourceResult("topics-partitions", ObservationSourceResult.Status.COMPLETE,
                            "poll-attempt:" + attemptIndex + "/topics-partitions", null)));
            if (feature.status() == FeatureMetadataEvidence.CollectionStatus.COLLECTED) {
                sources.add(new ObservationSourceResult("feature-metadata",
                        ObservationSourceResult.Status.COMPLETE,
                        "poll-attempt:" + attemptIndex + "/feature-metadata", null));
            } else {
                String detail = feature.error() == null
                        ? "Feature metadata is unavailable from the broker." : feature.error();
                sources.add(new ObservationSourceResult("feature-metadata",
                        feature.status() == FeatureMetadataEvidence.CollectionStatus.ERROR
                                ? ObservationSourceResult.Status.FAILED
                                : ObservationSourceResult.Status.UNAVAILABLE,
                        null, detail));
            }
            boolean complete = sources.stream().allMatch(
                    source -> source.status() == ObservationSourceResult.Status.COMPLETE);
            Instant completedAt = Instant.now();
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    completedAt, complete ? ObservationPollAttempt.Status.COMPLETE
                            : ObservationPollAttempt.Status.PARTIAL,
                    snapshot.observedAt(), sources, "observation:" + attemptIndex, null);
            return new PollCollectionResult(snapshot, attempt);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            Instant completedAt = Instant.now();
            String detail = "Metadata collection was interrupted.";
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    completedAt, ObservationPollAttempt.Status.FAILED, null,
                    List.of(new ObservationSourceResult("metadata-collection",
                            ObservationSourceResult.Status.FAILED, null, detail)),
                    null, detail);
            return new PollCollectionResult(null, attempt);
        } catch (SourceCollectionException exception) {
            Instant completedAt = Instant.now();
            String detail = exception.getMessage();
            List<ObservationSourceResult> sources = List.of(
                    sourceFailure("cluster", exception.source(), detail, attemptIndex),
                    sourceFailure("brokers", exception.source(), detail, attemptIndex),
                    sourceFailure("topics-partitions", exception.source(), detail, attemptIndex),
                    sourceFailure("feature-metadata", exception.source(), detail, attemptIndex));
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    completedAt, ObservationPollAttempt.Status.FAILED, null, sources, null, detail);
            return new PollCollectionResult(null, attempt);
        } catch (Exception exception) {
            Instant completedAt = Instant.now();
            String detail = exception.getClass().getSimpleName() + ": "
                    + (exception.getMessage() == null ? "no message returned" : exception.getMessage());
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    completedAt, ObservationPollAttempt.Status.FAILED, null,
                    List.of(new ObservationSourceResult("metadata-collection",
                            ObservationSourceResult.Status.FAILED, null, detail)), null, detail);
            return new PollCollectionResult(null, attempt);
        }
    }

    public record PollCollectionResult(ClusterMetadataSnapshot snapshot, ObservationPollAttempt attempt) {
        public PollCollectionResult {
            java.util.Objects.requireNonNull(attempt, "attempt is required");
            if ((snapshot == null) != (attempt.status() == ObservationPollAttempt.Status.FAILED)) {
                throw new IllegalArgumentException("snapshot and poll status do not match");
            }
        }
    }

    public ClusterMetadataSnapshot collect(Properties clientProperties, int timeoutMs)
            throws ExecutionException, InterruptedException, TimeoutException {

        if (clientProperties == null) {
            throw new IllegalArgumentException("clientProperties is required");
        }
        if (timeoutMs < MIN_TIMEOUT_MS || timeoutMs > MAX_TIMEOUT_MS) {
            throw new IllegalArgumentException("timeoutMs must be between "
                    + MIN_TIMEOUT_MS + " and " + MAX_TIMEOUT_MS);
        }

        Properties properties = new Properties();
        properties.putAll(clientProperties);
        if (!properties.containsKey(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG)
                || properties.getProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG).isBlank()) {
            throw new IllegalArgumentException("bootstrap.servers is required");
        }
        properties.put(AdminClientConfig.CLIENT_ID_CONFIG, "recoveryguard-metadata-snapshot");
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.toString(timeoutMs));
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(timeoutMs));

        Admin admin = Admin.create(properties);
        try {
            DescribeClusterResult cluster = admin.describeCluster();
            String clusterId = await("describeCluster.clusterId", cluster.clusterId(), timeoutMs);
            Collection<Node> nodes = await("describeCluster.nodes", cluster.nodes(), timeoutMs);

            List<String> topicNames = await(
                    "listTopics.names",
                    admin.listTopics(new ListTopicsOptions().listInternal(true)).names(),
                    timeoutMs).stream().sorted().toList();

            Map<String, TopicDescription> descriptions = topicNames.isEmpty()
                    ? Map.of()
                    : await(
                            "describeTopics.allTopicNames",
                            admin.describeTopics(topicNames).allTopicNames(),
                            timeoutMs);

            Instant observedAt = Instant.now();
            FeatureMetadataEvidence featureEvidence = collectFeatureMetadata(
                    admin, nodes, observedAt, timeoutMs);
            return toSnapshot(clusterId, observedAt, nodes, descriptions, featureEvidence);
        } finally {
            admin.close(ADMIN_CLOSE_TIMEOUT);
        }
    }

    private static ObservationSourceResult sourceFailure(
            String source, String failedSource, String detail, int attemptIndex) {
        List<String> sourceOrder = List.of(
                "cluster", "brokers", "topics-partitions", "feature-metadata");
        int sourcePosition = sourceOrder.indexOf(source);
        int failedPosition = sourceOrder.indexOf(failedSource);
        if (source.equals(failedSource)) {
            return new ObservationSourceResult(source, ObservationSourceResult.Status.FAILED,
                    null, detail);
        }
        if (sourcePosition >= 0 && failedPosition >= 0 && sourcePosition < failedPosition) {
            return new ObservationSourceResult(source, ObservationSourceResult.Status.COMPLETE,
                    "poll-attempt:" + attemptIndex + "/" + source, null);
        }
        return new ObservationSourceResult(source, ObservationSourceResult.Status.UNAVAILABLE,
                null, "Not collected because the " + failedSource + " request failed.");
    }

    private static final class SourceCollectionException extends RuntimeException {
        private final String source;

        private SourceCollectionException(String source, String operation, Throwable cause) {
            super("Kafka Admin source '" + source + "' failed at " + operation + ": "
                    + (cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage()),
                    cause);
            this.source = source;
        }

        private String source() {
            return source;
        }
    }

    private static <T> T await(String operation, KafkaFuture<T> future, int timeoutMs)
            throws ExecutionException, InterruptedException, TimeoutException {
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | ExecutionException exception) {
            String source = operation.startsWith("describeCluster.clusterId") ? "cluster"
                    : operation.startsWith("describeCluster.nodes") ? "brokers"
                    : operation.startsWith("listTopics") || operation.startsWith("describeTopics")
                            ? "topics-partitions" : "metadata";
            throw new SourceCollectionException(source, operation, exception);
        }
    }

    private static Set<Integer> nodeIds(Collection<Node> nodes) {
        if (nodes == null) {
            return Set.of();
        }
        return nodes.stream()
                .map(Node::id)
                .collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }

    private static FeatureMetadataEvidence collectFeatureMetadata(
            Admin admin, Collection<Node> nodes, Instant observedAt, int timeoutMs)
            throws InterruptedException {
        Node source = nodes.stream()
                .filter(node -> node != null)
                .min(java.util.Comparator.comparingInt(Node::id))
                .orElse(null);
        if (source == null) {
            return FeatureMetadataEvidence.unavailable(
                    observedAt, "No broker node was available for DescribeFeatures");
        }

        try {
            FeatureMetadata metadata = await(
                    "describeFeatures.node-" + source.id(),
                    admin.describeFeatures(new DescribeFeaturesOptions().nodeId(source.id()))
                            .featureMetadata(),
                    timeoutMs);
            Map<String, KafkaFeatureVersionSnapshot> features = new java.util.TreeMap<>();
            for (Map.Entry<String, SupportedVersionRange> entry : metadata.supportedFeatures().entrySet()) {
                SupportedVersionRange range = entry.getValue();
                features.put(entry.getKey(), new KafkaFeatureVersionSnapshot(
                        range.minVersion(), range.maxVersion(), null, null));
            }
            for (Map.Entry<String, FinalizedVersionRange> entry : metadata.finalizedFeatures().entrySet()) {
                FinalizedVersionRange range = entry.getValue();
                KafkaFeatureVersionSnapshot supported = features.get(entry.getKey());
                features.put(entry.getKey(), new KafkaFeatureVersionSnapshot(
                        supported == null ? null : supported.supportedMinVersion(),
                        supported == null ? null : supported.supportedMaxVersion(),
                        range.minVersionLevel(), range.maxVersionLevel()));
            }
            return new FeatureMetadataEvidence(observedAt, source.id(),
                    FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                    features, metadata.finalizedFeaturesEpoch().orElse(null), null);
        } catch (ExecutionException | TimeoutException | RuntimeException exception) {
            Throwable cause = exception instanceof ExecutionException && exception.getCause() != null
                    ? exception.getCause() : exception;
            String reason = cause.getClass().getSimpleName() + ": "
                    + (cause.getMessage() == null ? "no message returned" : cause.getMessage());
            return FeatureMetadataEvidence.error(observedAt, source.id(), reason);
        }
    }

    static ClusterMetadataSnapshot toSnapshot(
            String clusterId,
            Instant observedAt,
            Collection<Node> nodes,
            Map<String, TopicDescription> descriptions) {
        return toSnapshot(clusterId, observedAt, nodes, descriptions,
                FeatureMetadataEvidence.unavailable(observedAt,
                        "Feature metadata was not supplied to the snapshot mapper"));
    }

    static ClusterMetadataSnapshot toSnapshot(
            String clusterId,
            Instant observedAt,
            Collection<Node> nodes,
            Map<String, TopicDescription> descriptions,
            FeatureMetadataEvidence featureMetadataEvidence) {

        if (nodes == null || descriptions == null) {
            throw new IllegalArgumentException("Kafka metadata collections are required");
        }

        Set<Integer> brokerIds = new LinkedHashSet<>();
        for (Node node : nodes) {
            if (node == null) {
                throw new IllegalArgumentException("broker metadata cannot contain null");
            }
            brokerIds.add(node.id());
        }

        Map<Integer, String> brokerRacks = new LinkedHashMap<>();
        for (Node node : nodes) {
            if (node.hasRack() && node.rack() != null && !node.rack().isBlank()) {
                brokerRacks.put(node.id(), node.rack());
            }
        }

        Map<PartitionRef, PartitionMetadataSnapshot> partitions = new LinkedHashMap<>();
        descriptions.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    TopicDescription topic = entry.getValue();
                    if (topic == null) {
                        throw new IllegalArgumentException("topic description cannot be null");
                    }
                    for (TopicPartitionInfo partition : topic.partitions()) {
                        Set<Integer> replicas = nodeIds(partition.replicas());
                        Set<Integer> isr = nodeIds(partition.isr());
                        Integer leaderId = partition.leader() == null
                                ? null
                                : partition.leader().id();
                        Set<Integer> eligibleLeaderReplicas = nodeIds(partition.elr());
                        Set<Integer> lastKnownEligibleLeaderReplicas = nodeIds(partition.lastKnownElr());

                        PartitionRef reference = new PartitionRef(topic.name(), partition.partition());
                        PartitionMetadataSnapshot metadata = new PartitionMetadataSnapshot(
                                leaderId, replicas, isr,
                                eligibleLeaderReplicas, lastKnownEligibleLeaderReplicas);
                        if (partitions.put(reference, metadata) != null) {
                            throw new IllegalArgumentException(
                                    "duplicate partition metadata: " + reference);
                        }
                    }
                });

        return new ClusterMetadataSnapshot(
                clusterId, observedAt, brokerIds, partitions, brokerRacks, featureMetadataEvidence);
    }
}
