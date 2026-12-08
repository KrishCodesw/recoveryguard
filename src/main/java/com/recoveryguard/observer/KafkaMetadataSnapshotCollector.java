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
        List<ObservationSourceResult> sources = new java.util.ArrayList<>();
        try {
            ClusterMetadataSnapshot snapshot =
                    collectInternal(clientProperties, timeoutMs, sources, attemptIndex);
            if (sources.stream().noneMatch(source -> source.source().equals("feature-metadata"))) {
                Instant at = Instant.now();
                sources.add(new ObservationSourceResult("feature-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Feature metadata was not requested.", at, at));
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
            String detail = "Metadata collection was interrupted.";
            ensureFailedSource(sources, "metadata-client", detail);
            completeUnattemptedSources(sources, detail);
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    Instant.now(), ObservationPollAttempt.Status.FAILED, null,
                    sources, null, detail);
            return new PollCollectionResult(null, attempt);
        } catch (SourceCollectionException exception) {
            String detail = exception.getMessage();
            completeUnattemptedSources(sources, detail);
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    Instant.now(), ObservationPollAttempt.Status.FAILED, null,
                    sources, null, detail);
            return new PollCollectionResult(null, attempt);
        } catch (Exception exception) {
            String detail = exception.getClass().getSimpleName() + ": "
                    + (exception.getMessage() == null ? "no message returned" : exception.getMessage());
            ensureFailedSource(sources, "metadata-client", detail);
            completeUnattemptedSources(sources, detail);
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    Instant.now(), ObservationPollAttempt.Status.FAILED, null,
                    sources, null, detail);
            return new PollCollectionResult(null, attempt);
        }
    }

    private static void ensureFailedSource(List<ObservationSourceResult> sources,
                                           String source, String detail) {
        if (sources.stream().noneMatch(result -> result.status() == ObservationSourceResult.Status.FAILED)) {
            Instant at = Instant.now();
            sources.add(new ObservationSourceResult(source, ObservationSourceResult.Status.FAILED,
                    null, detail, at, at));
        }
    }

    private static void completeUnattemptedSources(List<ObservationSourceResult> sources,
                                                    String failureDetail) {
        List<String> expected = List.of(
                "cluster-identity", "broker-metadata", "topic-list",
                "partition-metadata", "feature-metadata");
        Set<String> recorded = sources.stream().map(ObservationSourceResult::source)
                .collect(java.util.stream.Collectors.toSet());
        for (String source : expected) {
            if (!recorded.contains(source)) {
                Instant at = Instant.now();
                sources.add(new ObservationSourceResult(source,
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Not attempted because collection stopped: " + failureDetail,
                        at, at));
            }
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
        return collectInternal(clientProperties, timeoutMs, null, -1);
    }

    private ClusterMetadataSnapshot collectInternal(Properties clientProperties, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex)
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
            String clusterId = await("cluster-identity", "describeCluster.clusterId",
                    cluster.clusterId(), timeoutMs, sourceResults, attemptIndex);
            Collection<Node> nodes = await("broker-metadata", "describeCluster.nodes",
                    cluster.nodes(), timeoutMs, sourceResults, attemptIndex);

            List<String> topicNames = await(
                    "topic-list", "listTopics.names",
                    admin.listTopics(new ListTopicsOptions().listInternal(true)).names(),
                    timeoutMs, sourceResults, attemptIndex).stream().sorted().toList();

            Map<String, TopicDescription> descriptions;
            if (topicNames.isEmpty()) {
                descriptions = Map.of();
                if (sourceResults != null) {
                    Instant at = Instant.now();
                    sourceResults.add(new ObservationSourceResult("partition-metadata",
                            ObservationSourceResult.Status.COMPLETE,
                            "poll-attempt:" + attemptIndex + "/partition-metadata",
                            "No topics were returned; no partition description request was required.",
                            at, at));
                }
            } else {
                descriptions = await("partition-metadata", "describeTopics.allTopicNames",
                        admin.describeTopics(topicNames).allTopicNames(),
                        timeoutMs, sourceResults, attemptIndex);
            }

            Instant observedAt = Instant.now();
            FeatureMetadataEvidence featureEvidence = collectFeatureMetadata(
                    admin, nodes, observedAt, timeoutMs, sourceResults, attemptIndex);
            return toSnapshot(clusterId, observedAt, nodes, descriptions, featureEvidence);
        } finally {
            admin.close(ADMIN_CLOSE_TIMEOUT);
        }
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

    private static <T> T await(String source, String operation, KafkaFuture<T> future,
                                int timeoutMs, List<ObservationSourceResult> sourceResults,
                                int attemptIndex)
            throws ExecutionException, InterruptedException, TimeoutException {
        Instant startedAt = Instant.now();
        try {
            T value = future.get(timeoutMs, TimeUnit.MILLISECONDS);
            Instant completedAt = Instant.now();
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult(source,
                        ObservationSourceResult.Status.COMPLETE,
                        "poll-attempt:" + attemptIndex + "/" + source, null,
                        startedAt, completedAt));
            }
            return value;
        } catch (TimeoutException | ExecutionException exception) {
            if (sourceResults == null) {
                if (exception instanceof TimeoutException timeout) throw timeout;
                throw (ExecutionException) exception;
            }
            Instant completedAt = Instant.now();
            String detail = "Kafka Admin operation '" + operation + "' failed: "
                    + (exception.getMessage() == null
                            ? exception.getClass().getSimpleName() : exception.getMessage());
            sourceResults.add(new ObservationSourceResult(source,
                    ObservationSourceResult.Status.FAILED, null, detail,
                    startedAt, completedAt));
            throw new SourceCollectionException(source, operation, exception);
        } catch (InterruptedException exception) {
            Instant completedAt = Instant.now();
            String detail = "Kafka Admin operation '" + operation + "' was interrupted.";
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult(source,
                        ObservationSourceResult.Status.FAILED, null, detail,
                        startedAt, completedAt));
            }
            throw exception;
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
            Admin admin, Collection<Node> nodes, Instant observedAt, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex)
            throws InterruptedException {
        Node source = nodes.stream()
                .filter(node -> node != null)
                .min(java.util.Comparator.comparingInt(Node::id))
                .orElse(null);
        if (source == null) {
            String detail = "No broker node was available for DescribeFeatures";
            if (sourceResults != null) {
                Instant at = Instant.now();
                sourceResults.add(new ObservationSourceResult("feature-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null, detail, at, at));
            }
            return FeatureMetadataEvidence.unavailable(observedAt, detail);
        }

        try {
            FeatureMetadata metadata = await(
                    "feature-metadata", "describeFeatures.node-" + source.id(),
                    admin.describeFeatures(new DescribeFeaturesOptions().nodeId(source.id()))
                            .featureMetadata(),
                    timeoutMs, sourceResults, attemptIndex);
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
            Throwable cause = exception.getCause() == null ? exception : exception.getCause();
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
