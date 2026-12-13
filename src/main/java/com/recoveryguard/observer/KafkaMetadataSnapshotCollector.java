package com.recoveryguard.observer;

import com.recoveryguard.security.SensitiveValueRedactor;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.QuorumReplicaEvidence;
import com.recoveryguard.evidence.KafkaFeatureVersionSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationSourceResult;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.BrokerNotAvailableException;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.QuorumInfo;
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
import java.util.function.Supplier;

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
    private static final int MAX_REQUEST_ATTEMPTS = 3;
    private static final int MAX_BROKERS_PER_SNAPSHOT = 1_000;
    private static final int MAX_TOPICS_PER_SNAPSHOT = 5_000;
    private static final int MAX_PARTITIONS_PER_SNAPSHOT = 5_000;
    private static final int MAX_PARTITION_MEMBERSHIP_ENTRIES = 50_000;
    private static final int MAX_FEATURES_PER_SNAPSHOT = 1_000;
    private static final long INITIAL_BACKOFF_MS = 100;
    private final AdminApiFactory adminFactory;

    @FunctionalInterface
    interface AdminApiFactory { AdminApi create(Properties properties); }

    interface AdminApi {
        org.apache.kafka.common.KafkaFuture<String> clusterId();
        org.apache.kafka.common.KafkaFuture<Collection<Node>> nodes();
        org.apache.kafka.common.KafkaFuture<Set<String>> topicNames();
        org.apache.kafka.common.KafkaFuture<Map<String, TopicDescription>> topicDescriptions(Collection<String> names);
        org.apache.kafka.common.KafkaFuture<FeatureMetadata> featureMetadata(int nodeId);
        org.apache.kafka.common.KafkaFuture<MetadataQuorumEvidence> metadataQuorum(Instant observedAt);
        void close(Duration timeout);
    }

    public KafkaMetadataSnapshotCollector() {
        this(properties -> new KafkaAdminAdapter(Admin.create(properties)));
    }

    KafkaMetadataSnapshotCollector(AdminApiFactory adminFactory) {
        this.adminFactory = java.util.Objects.requireNonNull(adminFactory, "adminFactory is required");
    }

    private static final class KafkaAdminAdapter implements AdminApi {
        private final Admin delegate;
        private KafkaAdminAdapter(Admin delegate) { this.delegate = delegate; }
        @Override public org.apache.kafka.common.KafkaFuture<String> clusterId() {
            return delegate.describeCluster().clusterId();
        }
        @Override public org.apache.kafka.common.KafkaFuture<Collection<Node>> nodes() {
            return delegate.describeCluster().nodes();
        }
        @Override public org.apache.kafka.common.KafkaFuture<Set<String>> topicNames() {
            return delegate.listTopics(new ListTopicsOptions().listInternal(true)).names();
        }
        @Override public org.apache.kafka.common.KafkaFuture<Map<String, TopicDescription>> topicDescriptions(
                Collection<String> names) { return delegate.describeTopics(names).allTopicNames(); }
        @Override public org.apache.kafka.common.KafkaFuture<FeatureMetadata> featureMetadata(int nodeId) {
            return delegate.describeFeatures(new DescribeFeaturesOptions().nodeId(nodeId)).featureMetadata();
        }
        @Override public org.apache.kafka.common.KafkaFuture<MetadataQuorumEvidence> metadataQuorum(
                Instant observedAt) {
            return delegate.describeMetadataQuorum().quorumInfo()
                    .thenApply(info -> mapMetadataQuorum(info, observedAt));
        }
        @Override public void close(Duration timeout) { delegate.close(timeout); }
    }

    /** Collects one poll and returns explicit success, partial, or failure evidence. */
    public PollCollectionResult collectWithEvidence(Properties clientProperties, int timeoutMs,
                                                     int attemptIndex)
            throws InterruptedException {
        return collectWithEvidence(clientProperties, timeoutMs, attemptIndex, Long.MAX_VALUE);
    }

    /** Collects one poll under the remaining investigation deadline. */
    public PollCollectionResult collectWithEvidence(Properties clientProperties, int timeoutMs,
                                                     int attemptIndex, long deadlineNanos)
            throws InterruptedException {
        Instant startedAt = Instant.now();
        List<ObservationSourceResult> sources = new java.util.ArrayList<>();
        try {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Capture thread was already interrupted");
            }
            ClusterMetadataSnapshot snapshot =
                    collectInternal(clientProperties, timeoutMs, sources, attemptIndex, deadlineNanos);
            if (sources.stream().noneMatch(source -> source.source().equals("feature-metadata"))) {
                sources.add(new ObservationSourceResult("feature-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Feature metadata was not requested."));
            }
            if (sources.stream().noneMatch(source -> source.source().equals("quorum-metadata"))) {
                sources.add(new ObservationSourceResult("quorum-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Metadata quorum evidence was not requested."));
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
            ObservationPollAttempt.Status status = sources.stream().anyMatch(
                    source -> source.status() == ObservationSourceResult.Status.COMPLETE)
                    ? ObservationPollAttempt.Status.PARTIAL : ObservationPollAttempt.Status.FAILED;
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    Instant.now(), status, null, sources, null, detail);
            return new PollCollectionResult(null, attempt);
        } catch (SourceCollectionException exception) {
            String detail = SensitiveValueRedactor.redactText(exception.getMessage());
            completeUnattemptedSources(sources, detail);
            boolean hasCompletedSource = sources.stream().anyMatch(
                    source -> source.status() == ObservationSourceResult.Status.COMPLETE);
            boolean malformedResponse = exception.getCause() instanceof IllegalArgumentException;
            ObservationPollAttempt.Status status = hasCompletedSource || malformedResponse
                    ? ObservationPollAttempt.Status.PARTIAL : ObservationPollAttempt.Status.FAILED;
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    Instant.now(), status, null, sources, null, detail);
            return new PollCollectionResult(null, attempt);
        } catch (Exception exception) {
            String detail = exception.getClass().getSimpleName() + ": "
                    + (SensitiveValueRedactor.redactText(exception.getMessage()) == null ? "no message returned" : SensitiveValueRedactor.redactText(exception.getMessage()));
            ensureFailedSource(sources, "metadata-client", detail);
            completeUnattemptedSources(sources, detail);
            ObservationPollAttempt.Status status = sources.stream().anyMatch(
                    source -> source.status() == ObservationSourceResult.Status.COMPLETE)
                    ? ObservationPollAttempt.Status.PARTIAL : ObservationPollAttempt.Status.FAILED;
            ObservationPollAttempt attempt = new ObservationPollAttempt(attemptIndex, startedAt,
                    Instant.now(), status, null, sources, null, detail);
            return new PollCollectionResult(null, attempt);
        }
    }

    private static void markSourceFailed(List<ObservationSourceResult> sources,
                                         String source, String detail) {
        if (sources == null) return;
        Instant completedAt = Instant.now();
        for (int index = 0; index < sources.size(); index++) {
            ObservationSourceResult existing = sources.get(index);
            if (existing.source().equals(source)) {
                Instant startedAt = existing.startedAt() == null ? completedAt : existing.startedAt();
                sources.set(index, new ObservationSourceResult(source,
                        ObservationSourceResult.Status.FAILED, null, detail, startedAt, completedAt));
                return;
            }
        }
        sources.add(new ObservationSourceResult(source, ObservationSourceResult.Status.FAILED,
                null, detail, completedAt, completedAt));
    }

    private static void ensureFailedSource(List<ObservationSourceResult> sources,
                                           String source, String detail) {
        if (sources.stream().noneMatch(result -> result.status() == ObservationSourceResult.Status.FAILED)) {
            sources.add(new ObservationSourceResult(source, ObservationSourceResult.Status.FAILED,
                    null, detail));
        }
    }

    private static void completeUnattemptedSources(List<ObservationSourceResult> sources,
                                                    String failureDetail) {
        List<String> expected = List.of(
                "cluster-identity", "broker-metadata", "topic-list",
                "partition-metadata", "feature-metadata", "quorum-metadata");
        Set<String> recorded = sources.stream().map(ObservationSourceResult::source)
                .collect(java.util.stream.Collectors.toSet());
        for (String source : expected) {
            if (!recorded.contains(source)) {
                sources.add(new ObservationSourceResult(source,
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Not attempted because collection stopped: " + failureDetail));
            }
        }
    }

    public record PollCollectionResult(ClusterMetadataSnapshot snapshot, ObservationPollAttempt attempt) {
        public PollCollectionResult {
            java.util.Objects.requireNonNull(attempt, "attempt is required");
            if (snapshot == null && attempt.status() == ObservationPollAttempt.Status.COMPLETE
                    || snapshot != null && attempt.status() == ObservationPollAttempt.Status.FAILED) {
                throw new IllegalArgumentException("snapshot and poll status do not match");
            }
        }
    }

    public ClusterMetadataSnapshot collect(Properties clientProperties, int timeoutMs)
            throws ExecutionException, InterruptedException, TimeoutException {
        return collectInternal(clientProperties, timeoutMs, null, -1, Long.MAX_VALUE);
    }

    private ClusterMetadataSnapshot collectInternal(Properties clientProperties, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex, long deadlineNanos)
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

        AdminApi admin = adminFactory.create(properties);
        try {
            String clusterId = await("cluster-identity", "describeCluster.clusterId",
                    admin::clusterId, timeoutMs, deadlineNanos, sourceResults, attemptIndex);
            Collection<Node> nodes = await("broker-metadata", "describeCluster.nodes",
                    admin::nodes, timeoutMs, deadlineNanos, sourceResults, attemptIndex);
            if (clusterId == null || clusterId.isBlank()) {
                markSourceFailed(sourceResults, "cluster-identity",
                        "Kafka returned malformed cluster identity");
                throw new IllegalArgumentException("Kafka returned malformed cluster identity");
            }
            if (nodes == null || nodes.isEmpty() || nodes.size() > MAX_BROKERS_PER_SNAPSHOT
                    || nodes.stream().anyMatch(java.util.Objects::isNull)) {
                markSourceFailed(sourceResults, "broker-metadata",
                        "Kafka returned malformed or oversized broker metadata");
                throw new IllegalArgumentException("Kafka returned malformed or oversized broker metadata");
            }

            Set<String> topicNameSet = await("topic-list", "listTopics.names", admin::topicNames,
                    timeoutMs, deadlineNanos, sourceResults, attemptIndex);
            if (topicNameSet == null || topicNameSet.stream().anyMatch(
                    name -> name == null || name.isBlank())) {
                markSourceFailed(sourceResults, "topic-list", "Kafka returned malformed topic names");
                throw new IllegalArgumentException("Kafka returned malformed topic names");
            }
            if (topicNameSet.size() > MAX_TOPICS_PER_SNAPSHOT) {
                markSourceFailed(sourceResults, "topic-list",
                        "Kafka topic response exceeds the configured snapshot bound");
                throw new IllegalArgumentException("Kafka topic response exceeds the configured snapshot bound");
            }
            List<String> topicNames = topicNameSet.stream().sorted().toList();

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
                List<String> requestedTopicNames = List.copyOf(topicNames);
                descriptions = await("partition-metadata", "describeTopics.allTopicNames",
                        () -> admin.topicDescriptions(requestedTopicNames),
                        timeoutMs, deadlineNanos, sourceResults, attemptIndex);
                if (descriptions == null || !descriptions.keySet().equals(Set.copyOf(requestedTopicNames))
                        || descriptions.values().stream().anyMatch(java.util.Objects::isNull)) {
                    markSourceFailed(sourceResults, "partition-metadata",
                            "Kafka returned incomplete topic descriptions");
                    throw new IllegalArgumentException("Kafka returned incomplete topic descriptions");
                }
            }

            Instant observedAt = Instant.now();
            FeatureMetadataEvidence featureEvidence = collectFeatureMetadata(
                    admin, nodes, observedAt, timeoutMs, sourceResults, attemptIndex, deadlineNanos);
            MetadataQuorumEvidence quorumEvidence = collectMetadataQuorum(
                    admin, observedAt, timeoutMs, sourceResults, attemptIndex, deadlineNanos);
            try {
                return toSnapshot(clusterId, observedAt, nodes, descriptions, featureEvidence, quorumEvidence);
            } catch (IllegalArgumentException exception) {
                markSourceFailed(sourceResults, "partition-metadata",
                        "Kafka returned malformed partition metadata: " + SensitiveValueRedactor.redactText(exception.getMessage()));
                throw exception;
            }
        } finally {
            long remainingNanos = deadlineNanos == Long.MAX_VALUE
                    ? ADMIN_CLOSE_TIMEOUT.toNanos()
                    : Math.max(0, deadlineNanos - System.nanoTime());
            Duration closeTimeout = Duration.ofNanos(
                    Math.min(ADMIN_CLOSE_TIMEOUT.toNanos(), remainingNanos));
            admin.close(closeTimeout);
        }
    }

    private static final class SourceCollectionException extends RuntimeException {
        private final String source;

        private SourceCollectionException(String source, String operation, Throwable cause) {
            super("Kafka Admin source '" + source + "' failed at " + operation + ": "
                    + cause.getClass().getSimpleName() + ": "
                    + (SensitiveValueRedactor.redactText(cause.getMessage()) == null ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage())),
                    cause);
            this.source = source;
        }

        private String source() {
            return source;
        }
    }

    private static <T> T await(String source, String operation,
            Supplier<org.apache.kafka.common.KafkaFuture<T>> request,
            int timeoutMs, long deadlineNanos,
            List<ObservationSourceResult> sourceResults, int attemptIndex)
            throws ExecutionException, InterruptedException, TimeoutException {
        Instant startedAt = Instant.now();
        Throwable lastFailure = null;
        for (int attempt = 1; attempt <= MAX_REQUEST_ATTEMPTS; attempt++) {
            long remainingNanos = deadlineNanos == Long.MAX_VALUE
                    ? TimeUnit.MILLISECONDS.toNanos(timeoutMs)
                    : deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                lastFailure = new TimeoutException("Overall investigation deadline expired");
                break;
            }
            long waitMs = Math.max(1, Math.min(timeoutMs,
                    TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
            try {
                T value = request.get().get(waitMs, TimeUnit.MILLISECONDS);
                if (value == null) throw new IllegalArgumentException("Kafka returned a null response for " + operation);
                if (sourceResults != null) sourceResults.add(new ObservationSourceResult(source,
                        ObservationSourceResult.Status.COMPLETE,
                        "poll-attempt:" + attemptIndex + "/" + source, null,
                        startedAt, Instant.now()));
                return value;
            } catch (InterruptedException exception) {
                if (sourceResults != null) sourceResults.add(new ObservationSourceResult(source,
                        ObservationSourceResult.Status.FAILED, null,
                        "Kafka Admin operation '" + operation + "' was interrupted.",
                        startedAt, Instant.now()));
                throw exception;
            } catch (ExecutionException | TimeoutException exception) {
                Throwable cause = exception instanceof ExecutionException && exception.getCause() != null
                        ? exception.getCause() : exception;
                lastFailure = cause;
                boolean retryable = exception instanceof TimeoutException || cause instanceof RetriableException;
                if (!retryable || attempt == MAX_REQUEST_ATTEMPTS) break;
                long backoff = INITIAL_BACKOFF_MS << (attempt - 1);
                long remaining = deadlineNanos == Long.MAX_VALUE
                        ? Long.MAX_VALUE : deadlineNanos - System.nanoTime();
                if (remaining <= TimeUnit.MILLISECONDS.toNanos(backoff)) {
                    lastFailure = new TimeoutException("Overall investigation deadline expired during retry backoff");
                    break;
                }
                Thread.sleep(backoff);
            } catch (RuntimeException exception) {
                lastFailure = exception;
                if (!(exception instanceof RetriableException) || attempt == MAX_REQUEST_ATTEMPTS) break;
                long backoff = INITIAL_BACKOFF_MS << (attempt - 1);
                long remaining = deadlineNanos == Long.MAX_VALUE
                        ? Long.MAX_VALUE : deadlineNanos - System.nanoTime();
                if (remaining <= TimeUnit.MILLISECONDS.toNanos(backoff)) {
                    lastFailure = new TimeoutException("Overall investigation deadline expired during retry backoff");
                    break;
                }
                Thread.sleep(backoff);
            }
        }
        String detail = "Kafka Admin operation '" + operation + "' failed after bounded attempts: "
                + (lastFailure == null ? "unknown failure"
                : lastFailure.getClass().getSimpleName() + ": " + SensitiveValueRedactor.redactText(lastFailure.getMessage()));
        if (sourceResults != null) {
            sourceResults.add(new ObservationSourceResult(source,
                    ObservationSourceResult.Status.FAILED, null, detail, startedAt, Instant.now()));
            throw new SourceCollectionException(source, operation,
                    lastFailure instanceof Exception e ? e : new RuntimeException(lastFailure));
        }
        if (lastFailure instanceof TimeoutException timeout) throw timeout;
        if (lastFailure instanceof ExecutionException execution) throw execution;
        if (lastFailure instanceof Exception exception) throw new ExecutionException(exception);
        throw new ExecutionException(new IllegalStateException(detail));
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
            AdminApi admin, Collection<Node> nodes, Instant observedAt, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex, long deadlineNanos)
            throws InterruptedException {
        Node source = nodes.stream()
                .filter(node -> node != null)
                .min(java.util.Comparator.comparingInt(Node::id))
                .orElse(null);
        if (source == null) {
            String detail = "No broker node was available for DescribeFeatures";
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("feature-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null, detail));
            }
            return FeatureMetadataEvidence.unavailable(observedAt, detail);
        }

        try {
            FeatureMetadata metadata = await(
                    "feature-metadata", "describeFeatures.node-" + source.id(),
                    () -> admin.featureMetadata(source.id()),
                    timeoutMs, deadlineNanos, sourceResults, attemptIndex);
            if (metadata.supportedFeatures() == null || metadata.finalizedFeatures() == null
                    || metadata.supportedFeatures().size() > MAX_FEATURES_PER_SNAPSHOT
                    || metadata.finalizedFeatures().size() > MAX_FEATURES_PER_SNAPSHOT) {
                throw new IllegalArgumentException("Kafka returned incomplete or oversized feature metadata");
            }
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
                    + (SensitiveValueRedactor.redactText(cause.getMessage()) == null ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage()));
            markSourceFailed(sourceResults, "feature-metadata", reason);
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

    private static MetadataQuorumEvidence collectMetadataQuorum(
            AdminApi admin, Instant observedAt, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex, long deadlineNanos)
            throws InterruptedException {
        Instant startedAt = Instant.now();
        try {
            MetadataQuorumEvidence evidence = await(
                    "quorum-metadata", "describeMetadataQuorum.quorumInfo",
                    () -> admin.metadataQuorum(observedAt),
                    timeoutMs, deadlineNanos, null, attemptIndex);
            if (!observedAt.equals(evidence.observedAt())) {
                throw new IllegalArgumentException("Kafka returned quorum evidence with a mismatched observation time");
            }
            ObservationSourceResult.Status sourceStatus = switch (evidence.status()) {
                case COLLECTED -> ObservationSourceResult.Status.COMPLETE;
                case UNSUPPORTED -> ObservationSourceResult.Status.UNSUPPORTED;
                case UNAVAILABLE -> ObservationSourceResult.Status.UNAVAILABLE;
                case ERROR -> ObservationSourceResult.Status.FAILED;
            };
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("quorum-metadata", sourceStatus,
                        evidence.status() == MetadataQuorumEvidence.CollectionStatus.COLLECTED
                                ? "poll-attempt:" + attemptIndex + "/quorum-metadata" : null,
                        evidence.detail(), startedAt, Instant.now()));
            }
            return evidence;
        } catch (InterruptedException exception) {
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("quorum-metadata",
                        ObservationSourceResult.Status.FAILED, null,
                        "DescribeMetadataQuorum was interrupted.", startedAt, Instant.now()));
            }
            throw exception;
        } catch (ExecutionException | TimeoutException | RuntimeException exception) {
            Throwable cause = exception instanceof ExecutionException && exception.getCause() != null
                    ? exception.getCause() : exception;
            String detail = cause.getClass().getSimpleName() + ": "
                    + (SensitiveValueRedactor.redactText(cause.getMessage()) == null ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage()));
            MetadataQuorumEvidence evidence;
            ObservationSourceResult.Status sourceStatus;
            if (cause instanceof UnsupportedVersionException) {
                evidence = MetadataQuorumEvidence.unsupported(observedAt, detail);
                sourceStatus = ObservationSourceResult.Status.UNSUPPORTED;
            } else if (cause instanceof BrokerNotAvailableException
                    || cause instanceof LeaderNotAvailableException
                    || cause instanceof TimeoutException
                    || cause instanceof org.apache.kafka.common.errors.TimeoutException
                    || cause instanceof DisconnectException
                    || cause instanceof NetworkException) {
                evidence = MetadataQuorumEvidence.unavailable(observedAt, detail);
                sourceStatus = ObservationSourceResult.Status.UNAVAILABLE;
            } else {
                evidence = MetadataQuorumEvidence.error(observedAt, detail);
                sourceStatus = ObservationSourceResult.Status.FAILED;
            }
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("quorum-metadata",
                        sourceStatus, null, detail, startedAt, Instant.now()));
            }
            return evidence;
        }
    }

    static MetadataQuorumEvidence mapMetadataQuorum(QuorumInfo info, Instant observedAt) {
        if (info == null || info.voters() == null || info.observers() == null
                || info.voters().isEmpty()
                || info.voters().size() + info.observers().size() > MAX_BROKERS_PER_SNAPSHOT) {
            throw new IllegalArgumentException("Kafka returned malformed or oversized metadata quorum state");
        }
        Set<Integer> replicaIds = new LinkedHashSet<>();
        for (QuorumInfo.ReplicaState replica : info.voters()) {
            if (replica == null || replica.replicaId() < 0 || !replicaIds.add(replica.replicaId())) {
                throw new IllegalArgumentException("Kafka returned a null, negative, or duplicate quorum voter");
            }
        }
        for (QuorumInfo.ReplicaState replica : info.observers()) {
            if (replica == null || replica.replicaId() < 0 || !replicaIds.add(replica.replicaId())) {
                throw new IllegalArgumentException("Kafka returned a null, negative, or duplicate quorum observer");
            }
        }
        QuorumInfo.ReplicaState leader = info.voters().stream()
                .filter(replica -> replica.replicaId() == info.leaderId())
                .findFirst().orElse(null);
        if (info.leaderId() >= 0 && leader == null) {
            throw new IllegalArgumentException("Kafka quorum leader is not present in the voter set");
        }
        long leaderLogEndOffset = leader == null ? -1L : leader.logEndOffset();
        List<QuorumReplicaEvidence> voters = info.voters().stream()
                .map(replica -> mapQuorumReplica(replica, leaderLogEndOffset))
                .toList();
        List<QuorumReplicaEvidence> observers = info.observers().stream()
                .map(replica -> mapQuorumReplica(replica, leaderLogEndOffset))
                .toList();
        return new MetadataQuorumEvidence(
                observedAt,
                MetadataQuorumEvidence.CollectionStatus.COLLECTED,
                info.leaderId() < 0 ? null : info.leaderId(),
                info.leaderEpoch() < 0 ? null : info.leaderEpoch(),
                info.highWatermark() < 0 ? null : info.highWatermark(),
                voters, observers, null);
    }

    private static QuorumReplicaEvidence mapQuorumReplica(
            QuorumInfo.ReplicaState replica, long leaderLogEndOffset) {
        long logEndOffset = replica.logEndOffset();
        Long knownLogEndOffset = logEndOffset < 0 ? null : logEndOffset;
        Long lagBehindLeader = leaderLogEndOffset < 0 || logEndOffset < 0
                ? null : leaderLogEndOffset - logEndOffset;
        String directoryId = replica.replicaDirectoryId() == null
                || org.apache.kafka.common.Uuid.ZERO_UUID.equals(replica.replicaDirectoryId())
                ? null : replica.replicaDirectoryId().toString();
        Long lastFetch = replica.lastFetchTimestamp().isPresent()
                && replica.lastFetchTimestamp().getAsLong() >= 0
                ? replica.lastFetchTimestamp().getAsLong() : null;
        Long lastCaughtUp = replica.lastCaughtUpTimestamp().isPresent()
                && replica.lastCaughtUpTimestamp().getAsLong() >= 0
                ? replica.lastCaughtUpTimestamp().getAsLong() : null;
        return new QuorumReplicaEvidence(replica.replicaId(), directoryId,
                knownLogEndOffset, lagBehindLeader, lastFetch, lastCaughtUp);
    }

    static ClusterMetadataSnapshot toSnapshot(
            String clusterId,
            Instant observedAt,
            Collection<Node> nodes,
            Map<String, TopicDescription> descriptions,
            FeatureMetadataEvidence featureMetadataEvidence) {
        return toSnapshot(clusterId, observedAt, nodes, descriptions, featureMetadataEvidence,
                MetadataQuorumEvidence.unavailable(observedAt,
                        "Metadata quorum evidence was not supplied to the snapshot mapper"));
    }

    static ClusterMetadataSnapshot toSnapshot(
            String clusterId,
            Instant observedAt,
            Collection<Node> nodes,
            Map<String, TopicDescription> descriptions,
            FeatureMetadataEvidence featureMetadataEvidence,
            MetadataQuorumEvidence metadataQuorumEvidence) {

        if (nodes == null || nodes.isEmpty() || descriptions == null) {
            throw new IllegalArgumentException("Kafka metadata collections are required");
        }

        if (nodes.size() > MAX_BROKERS_PER_SNAPSHOT) {
            throw new IllegalArgumentException("Kafka broker response exceeds the configured snapshot bound");
        }
        int partitionCount = 0;
        int membershipEntries = 0;
        for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
            TopicDescription topic = entry.getValue();
            if (topic == null || topic.partitions() == null || topic.partitions().isEmpty()
                    || !entry.getKey().equals(topic.name())) {
                throw new IllegalArgumentException("Kafka returned malformed topic metadata");
            }
            partitionCount = Math.addExact(partitionCount, topic.partitions().size());
            if (partitionCount > MAX_PARTITIONS_PER_SNAPSHOT) {
                throw new IllegalArgumentException("Kafka partition response exceeds the configured snapshot bound");
            }
            Set<Integer> topicPartitionIds = new LinkedHashSet<>();
            for (TopicPartitionInfo partition : topic.partitions()) {
                if (partition == null || partition.partition() < 0
                        || !topicPartitionIds.add(partition.partition())
                        || partition.replicas() == null || partition.replicas().isEmpty()
                        || partition.isr() == null) {
                    throw new IllegalArgumentException("Kafka returned malformed partition metadata");
                }
                membershipEntries = Math.addExact(membershipEntries,
                        partition.replicas().size() + partition.isr().size()
                                + (partition.elr() == null ? 0 : partition.elr().size())
                                + (partition.lastKnownElr() == null ? 0 : partition.lastKnownElr().size()));
                if (membershipEntries > MAX_PARTITION_MEMBERSHIP_ENTRIES) {
                    throw new IllegalArgumentException("Kafka partition membership exceeds the configured snapshot bound");
                }
            }
            for (int expectedPartitionId = 0;
                    expectedPartitionId < topic.partitions().size(); expectedPartitionId++) {
                if (!topicPartitionIds.contains(expectedPartitionId)) {
                    throw new IllegalArgumentException("Kafka returned a partition ID gap for topic "
                            + topic.name() + ": missing partition " + expectedPartitionId);
                }
            }
        }

        Set<Integer> brokerIds = new LinkedHashSet<>();
        for (Node node : nodes) {
            if (node == null) {
                throw new IllegalArgumentException("broker metadata cannot contain null");
            }
            if (!brokerIds.add(node.id())) {
                throw new IllegalArgumentException("Kafka returned duplicate broker metadata");
            }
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
                    Set<Integer> seenPartitionIds = new LinkedHashSet<>();
                    for (TopicPartitionInfo partition : topic.partitions()) {
                        if (partition == null || !seenPartitionIds.add(partition.partition())
                                || partition.replicas() == null || partition.replicas().isEmpty()
                                || partition.isr() == null) {
                            throw new IllegalArgumentException("Kafka returned malformed partition metadata");
                        }
                        Set<Integer> replicas = nodeIds(partition.replicas());
                        Set<Integer> isr = nodeIds(partition.isr());
                        Integer leaderId = partition.leader() == null
                                ? null
                                : partition.leader().id();
                        if (!replicas.containsAll(isr)
                                || leaderId != null && !replicas.contains(leaderId)) {
                            throw new IllegalArgumentException("Kafka returned inconsistent partition membership");
                        }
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
                clusterId, observedAt, brokerIds, partitions, brokerRacks,
                featureMetadataEvidence, metadataQuorumEvidence);
    }
}
