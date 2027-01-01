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
import com.recoveryguard.evidence.ReassignmentEvidence;
import com.recoveryguard.evidence.ReplicaLogDirectoryEvidence;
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
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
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
        org.apache.kafka.common.KafkaFuture<FeatureMetadata> featureMetadata();
        org.apache.kafka.common.KafkaFuture<MetadataQuorumEvidence> metadataQuorum(Instant observedAt);
        default org.apache.kafka.common.KafkaFuture<Map<TopicPartition, PartitionReassignment>>
                partitionReassignments() {
            throw new UnsupportedVersionException(
                    "Partition reassignment evidence is not provided by this Admin implementation");
        }
        default Map<Integer, org.apache.kafka.common.KafkaFuture<Map<String, LogDirDescription>>>
                logDirectoryDescriptions(Collection<Integer> brokerIds) {
            Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> unsupported = new LinkedHashMap<>();
            for (Integer brokerId : brokerIds) {
                org.apache.kafka.common.internals.KafkaFutureImpl<Map<String, LogDirDescription>> future =
                        new org.apache.kafka.common.internals.KafkaFutureImpl<>();
                future.completeExceptionally(new UnsupportedVersionException(
                        "Log-directory evidence is not provided by this Admin implementation"));
                unsupported.put(brokerId, future);
            }
            return unsupported;
        }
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
        @Override public org.apache.kafka.common.KafkaFuture<FeatureMetadata> featureMetadata() {
            return delegate.describeFeatures(new DescribeFeaturesOptions()).featureMetadata();
        }
        @Override public org.apache.kafka.common.KafkaFuture<MetadataQuorumEvidence> metadataQuorum(
                Instant observedAt) {
            return delegate.describeMetadataQuorum().quorumInfo()
                    .thenApply(info -> mapMetadataQuorum(info, observedAt));
        }
        @Override public org.apache.kafka.common.KafkaFuture<Map<TopicPartition, PartitionReassignment>>
                partitionReassignments() {
            return delegate.listPartitionReassignments().reassignments();
        }
        @Override public Map<Integer, org.apache.kafka.common.KafkaFuture<Map<String, LogDirDescription>>>
                logDirectoryDescriptions(Collection<Integer> brokerIds) {
            return delegate.describeLogDirs(brokerIds).descriptions();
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
            if (sources.stream().noneMatch(source -> source.source().equals("reassignment-metadata"))) {
                sources.add(new ObservationSourceResult("reassignment-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Partition reassignment evidence was not requested."));
            }
            if (sources.stream().noneMatch(source -> source.source().equals("log-directory-metadata"))) {
                sources.add(new ObservationSourceResult("log-directory-metadata",
                        ObservationSourceResult.Status.UNAVAILABLE, null,
                        "Log-directory evidence was not requested."));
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
                "partition-metadata", "feature-metadata", "quorum-metadata",
                "reassignment-metadata", "log-directory-metadata");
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
                    admin, observedAt, timeoutMs, sourceResults, attemptIndex, deadlineNanos);
            MetadataQuorumEvidence quorumEvidence = collectMetadataQuorum(
                    admin, observedAt, timeoutMs, sourceResults, attemptIndex, deadlineNanos);
            ReassignmentEvidence reassignmentEvidence = collectReassignmentMetadata(
                    admin, observedAt, timeoutMs, sourceResults, attemptIndex, deadlineNanos);
            ReplicaLogDirectoryEvidence logDirectoryEvidence = collectLogDirectoryMetadata(
                    admin, observedAt, nodes, timeoutMs, sourceResults, attemptIndex, deadlineNanos);
            try {
                return toSnapshot(clusterId, observedAt, nodes, descriptions, featureEvidence,
                        quorumEvidence, reassignmentEvidence, logDirectoryEvidence);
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
            AdminApi admin, Instant observedAt, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex, long deadlineNanos)
            throws InterruptedException {
        try {
            // Do not pin this request to a broker ID from cluster metadata.
            // That broker can be offline while other brokers remain available.
            // Kafka's default Admin provider selects an available broker/controller.
            FeatureMetadata metadata = await(
                    "feature-metadata", "describeFeatures",
                    admin::featureMetadata,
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
            // Kafka's automatic node selection does not expose the responding node ID.
            return new FeatureMetadataEvidence(observedAt, null,
                    FeatureMetadataEvidence.CollectionStatus.COLLECTED,
                    features, metadata.finalizedFeaturesEpoch().orElse(null), null);
        } catch (ExecutionException | TimeoutException | RuntimeException exception) {
            Throwable cause = exception.getCause() == null ? exception : exception.getCause();
            String reason = cause.getClass().getSimpleName() + ": "
                    + (SensitiveValueRedactor.redactText(cause.getMessage()) == null ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage()));
            markSourceFailed(sourceResults, "feature-metadata", reason);
            return FeatureMetadataEvidence.error(observedAt, reason);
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

    private static ReassignmentEvidence collectReassignmentMetadata(
            AdminApi admin, Instant observedAt, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex, long deadlineNanos)
            throws InterruptedException {
        Instant startedAt = Instant.now();
        try {
            Map<TopicPartition, PartitionReassignment> raw = await(
                    "reassignment-metadata", "listPartitionReassignments.reassignments",
                    admin::partitionReassignments, timeoutMs, deadlineNanos, null, attemptIndex);
            ReassignmentEvidence evidence = mapReassignments(raw, observedAt);
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("reassignment-metadata",
                        ObservationSourceResult.Status.COMPLETE,
                        "poll-attempt:" + attemptIndex + "/reassignment-metadata",
                        null, startedAt, Instant.now()));
            }
            return evidence;
        } catch (InterruptedException exception) {
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("reassignment-metadata",
                        ObservationSourceResult.Status.FAILED, null,
                        "ListPartitionReassignments was interrupted.", startedAt, Instant.now()));
            }
            throw exception;
        } catch (ExecutionException | TimeoutException | RuntimeException exception) {
            Throwable cause = exception instanceof ExecutionException && exception.getCause() != null
                    ? exception.getCause() : exception;
            String detail = cause.getClass().getSimpleName() + ": "
                    + (SensitiveValueRedactor.redactText(cause.getMessage()) == null
                    ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage()));
            ReassignmentEvidence evidence;
            ObservationSourceResult.Status sourceStatus;
            if (cause instanceof UnsupportedVersionException) {
                evidence = ReassignmentEvidence.unsupported(observedAt, detail);
                sourceStatus = ObservationSourceResult.Status.UNSUPPORTED;
            } else if (isUnavailableCause(cause)) {
                evidence = ReassignmentEvidence.unavailable(observedAt, detail);
                sourceStatus = ObservationSourceResult.Status.UNAVAILABLE;
            } else {
                evidence = ReassignmentEvidence.error(observedAt, detail);
                sourceStatus = ObservationSourceResult.Status.FAILED;
            }
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("reassignment-metadata",
                        sourceStatus, null, detail, startedAt, Instant.now()));
            }
            return evidence;
        }
    }

    static ReassignmentEvidence mapReassignments(
            Map<TopicPartition, PartitionReassignment> raw, Instant observedAt) {
        if (raw == null) {
            throw new IllegalArgumentException("Kafka returned a null partition reassignment response");
        }
        Map<PartitionRef, ReassignmentEvidence.ReplicaReassignment> mapped = new LinkedHashMap<>();
        for (Map.Entry<TopicPartition, PartitionReassignment> entry : raw.entrySet()) {
            TopicPartition topicPartition = entry.getKey();
            PartitionReassignment reassignment = entry.getValue();
            if (topicPartition == null || topicPartition.topic() == null
                    || topicPartition.topic().isBlank() || topicPartition.partition() < 0
                    || reassignment == null || reassignment.replicas() == null
                    || reassignment.addingReplicas() == null
                    || reassignment.removingReplicas() == null) {
                throw new IllegalArgumentException("Kafka returned malformed partition reassignment metadata");
            }
            ReassignmentEvidence.ReplicaReassignment value;
            try {
                value = new ReassignmentEvidence.ReplicaReassignment(
                        Set.copyOf(reassignment.replicas()),
                        Set.copyOf(reassignment.addingReplicas()),
                        Set.copyOf(reassignment.removingReplicas()));
            } catch (IllegalArgumentException | NullPointerException exception) {
                throw new IllegalArgumentException(
                        "Kafka returned malformed partition reassignment metadata: " + exception.getMessage(),
                        exception);
            }
            PartitionRef reference = new PartitionRef(topicPartition.topic(), topicPartition.partition());
            if (mapped.put(reference, value) != null) {
                throw new IllegalArgumentException("Kafka returned duplicate partition reassignment metadata");
            }
        }
        return ReassignmentEvidence.collected(observedAt, mapped);
    }

    private static ReplicaLogDirectoryEvidence collectLogDirectoryMetadata(
            AdminApi admin, Instant observedAt, Collection<Node> nodes, int timeoutMs,
            List<ObservationSourceResult> sourceResults, int attemptIndex, long deadlineNanos)
            throws InterruptedException {
        Instant startedAt = Instant.now();
        List<Integer> brokerIds = nodes.stream().map(Node::id).distinct().sorted().toList();
        Map<Integer, ReplicaLogDirectoryEvidence.BrokerLogDirectory> brokers = new LinkedHashMap<>();
        try {
            Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> futures;
            try {
                futures = admin.logDirectoryDescriptions(brokerIds);
            } catch (RuntimeException exception) {
                ReplicaLogDirectoryEvidence evidence = logDirectoryFailure(observedAt, exception);
                addLogDirectorySource(sourceResults, sourceStatusFor(evidence.status()), evidence.detail(),
                        startedAt, attemptIndex);
                return evidence;
            }
            if (futures == null) {
                String detail = "Kafka returned a null log-directory response";
                if (sourceResults != null) {
                    sourceResults.add(new ObservationSourceResult("log-directory-metadata",
                            ObservationSourceResult.Status.FAILED, null, detail, startedAt, Instant.now()));
                }
                return ReplicaLogDirectoryEvidence.error(observedAt, detail);
            }
            for (Integer brokerId : brokerIds) {
                KafkaFuture<Map<String, LogDirDescription>> future = futures.get(brokerId);
                if (future == null) {
                    brokers.put(brokerId, ReplicaLogDirectoryEvidence.BrokerLogDirectory.failed(
                            brokerId, ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.FAILED,
                            "Kafka returned no log-directory future for broker " + brokerId));
                    continue;
                }
                BrokerLogOutcome outcome = awaitBrokerLogDirectories(future, timeoutMs, deadlineNanos);
                if (outcome.directories() != null) {
                    try {
                        brokers.put(brokerId, mapLogDirectoryDescriptions(brokerId, outcome.directories()));
                    } catch (IllegalArgumentException exception) {
                        brokers.put(brokerId, ReplicaLogDirectoryEvidence.BrokerLogDirectory.failed(
                                brokerId, ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.FAILED,
                                "Kafka returned malformed log-directory metadata: "
                                        + SensitiveValueRedactor.redactText(exception.getMessage())));
                    }
                } else {
                    brokers.put(brokerId, ReplicaLogDirectoryEvidence.BrokerLogDirectory.failed(
                            brokerId, outcome.status(), outcome.detail()));
                }
            }
            ReplicaLogDirectoryEvidence evidence = aggregateLogDirectoryEvidence(
                    observedAt, brokers);
            addLogDirectorySource(sourceResults, sourceStatusFor(evidence.status()),
                    evidence.detail() == null ? null : evidence.detail(),
                    startedAt, attemptIndex);
            return evidence;
        } catch (InterruptedException exception) {
            if (sourceResults != null) {
                sourceResults.add(new ObservationSourceResult("log-directory-metadata",
                        ObservationSourceResult.Status.FAILED, null,
                        "DescribeLogDirs was interrupted.", startedAt, Instant.now()));
            }
            throw exception;
        }
    }

    private static void addLogDirectorySource(List<ObservationSourceResult> sourceResults,
            ObservationSourceResult.Status status, String detail, Instant startedAt, int attemptIndex) {
        if (sourceResults == null) return;
        String evidenceRef = status == ObservationSourceResult.Status.COMPLETE
                ? "poll-attempt:" + attemptIndex + "/log-directory-metadata" : null;
        String sourceDetail = detail;
        if (status != ObservationSourceResult.Status.COMPLETE && status != ObservationSourceResult.Status.PARTIAL
                && sourceDetail == null) {
            sourceDetail = "Log-directory collection did not complete.";
        }
        sourceResults.add(new ObservationSourceResult("log-directory-metadata",
                status, evidenceRef, sourceDetail, startedAt, Instant.now()));
    }

    private static ObservationSourceResult.Status sourceStatusFor(
            ReplicaLogDirectoryEvidence.CollectionStatus status) {
        return switch (status) {
            case COLLECTED -> ObservationSourceResult.Status.COMPLETE;
            case PARTIAL -> ObservationSourceResult.Status.PARTIAL;
            case UNSUPPORTED -> ObservationSourceResult.Status.UNSUPPORTED;
            case UNAVAILABLE -> ObservationSourceResult.Status.UNAVAILABLE;
            case ERROR -> ObservationSourceResult.Status.FAILED;
        };
    }

    private static ReplicaLogDirectoryEvidence logDirectoryFailure(
            Instant observedAt, Throwable cause) {
        String detail = cause.getClass().getSimpleName() + ": "
                + (SensitiveValueRedactor.redactText(cause.getMessage()) == null
                ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage()));
        if (cause instanceof UnsupportedVersionException) {
            return ReplicaLogDirectoryEvidence.unsupported(observedAt, detail);
        }
        if (isUnavailableCause(cause)) {
            return ReplicaLogDirectoryEvidence.unavailable(observedAt, detail);
        }
        return ReplicaLogDirectoryEvidence.error(observedAt, detail);
    }

    private static boolean isUnavailableCause(Throwable cause) {
        return cause instanceof BrokerNotAvailableException
                || cause instanceof LeaderNotAvailableException
                || cause instanceof TimeoutException
                || cause instanceof org.apache.kafka.common.errors.TimeoutException
                || cause instanceof DisconnectException
                || cause instanceof NetworkException;
    }

    private record BrokerLogOutcome(
            Map<String, LogDirDescription> directories,
            ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status status,
            String detail) { }

    private static BrokerLogOutcome awaitBrokerLogDirectories(
            KafkaFuture<Map<String, LogDirDescription>> future, int timeoutMs, long deadlineNanos)
            throws InterruptedException {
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
                Map<String, LogDirDescription> value = future.get(waitMs, TimeUnit.MILLISECONDS);
                if (value == null) {
                    return new BrokerLogOutcome(null,
                            ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.FAILED,
                            "Kafka returned a null log-directory response");
                }
                return new BrokerLogOutcome(value,
                        ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED, null);
            } catch (InterruptedException exception) {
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
                    lastFailure = new TimeoutException(
                            "Overall investigation deadline expired during retry backoff");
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
                    lastFailure = new TimeoutException(
                            "Overall investigation deadline expired during retry backoff");
                    break;
                }
                Thread.sleep(backoff);
            }
        }
        Throwable cause = lastFailure == null ? new IllegalStateException("unknown failure") : lastFailure;
        String detail = cause.getClass().getSimpleName() + ": "
                + (SensitiveValueRedactor.redactText(cause.getMessage()) == null
                ? "no message returned" : SensitiveValueRedactor.redactText(cause.getMessage()));
        ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status status;
        if (cause instanceof UnsupportedVersionException) {
            status = ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.UNSUPPORTED;
        } else if (isUnavailableCause(cause)) {
            status = ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.UNAVAILABLE;
        } else {
            status = ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.FAILED;
        }
        return new BrokerLogOutcome(null, status, detail);
    }

    static ReplicaLogDirectoryEvidence.BrokerLogDirectory mapLogDirectoryDescriptions(
            int brokerId, Map<String, LogDirDescription> directories) {
        if (directories == null) {
            throw new IllegalArgumentException("Kafka returned a null broker log-directory map");
        }
        Map<String, ReplicaLogDirectoryEvidence.LogDirectory> mapped = new LinkedHashMap<>();
        for (Map.Entry<String, LogDirDescription> entry : directories.entrySet()) {
            String path = entry.getKey();
            LogDirDescription description = entry.getValue();
            if (path == null || path.isBlank() || description == null || description.replicaInfos() == null) {
                throw new IllegalArgumentException("Kafka returned malformed log-directory metadata");
            }
            Map<PartitionRef, ReplicaLogDirectoryEvidence.ReplicaLogState> replicas = new LinkedHashMap<>();
            for (Map.Entry<TopicPartition, ReplicaInfo> replicaEntry
                    : description.replicaInfos().entrySet()) {
                TopicPartition topicPartition = replicaEntry.getKey();
                ReplicaInfo replicaInfo = replicaEntry.getValue();
                if (topicPartition == null || topicPartition.topic() == null
                        || topicPartition.topic().isBlank() || topicPartition.partition() < 0
                        || replicaInfo == null || replicaInfo.size() < 0) {
                    throw new IllegalArgumentException("Kafka returned malformed replica log-directory metadata");
                }
                PartitionRef reference = new PartitionRef(
                        topicPartition.topic(), topicPartition.partition());
                Long offsetLag = replicaInfo.offsetLag() < 0 ? null : replicaInfo.offsetLag();
                ReplicaLogDirectoryEvidence.ReplicaLogState state =
                        new ReplicaLogDirectoryEvidence.ReplicaLogState(
                                replicaInfo.size(), offsetLag, replicaInfo.isFuture());
                if (replicas.put(reference, state) != null) {
                    throw new IllegalArgumentException("Kafka returned duplicate replica log-directory metadata");
                }
            }
            org.apache.kafka.common.errors.ApiException error = description.error();
            String errorText = null;
            if (error != null) {
                String message = SensitiveValueRedactor.redactText(error.getMessage());
                errorText = error.getClass().getSimpleName()
                        + (message == null || message.isBlank() ? "" : ": " + message);
            }
            java.util.OptionalLong totalBytes = description.totalBytes();
            java.util.OptionalLong usableBytes = description.usableBytes();
            mapped.put(path, new ReplicaLogDirectoryEvidence.LogDirectory(
                    path, error != null, errorText, replicas,
                    totalBytes.isPresent() && totalBytes.getAsLong() >= 0
                            ? totalBytes.getAsLong() : null,
                    usableBytes.isPresent() && usableBytes.getAsLong() >= 0
                            ? usableBytes.getAsLong() : null));
        }
        return ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(brokerId, mapped);
    }

    private static ReplicaLogDirectoryEvidence aggregateLogDirectoryEvidence(
            Instant observedAt,
            Map<Integer, ReplicaLogDirectoryEvidence.BrokerLogDirectory> brokers) {
        boolean anyCollected = brokers.values().stream().anyMatch(broker ->
                broker.status() == ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED);
        long failedBrokers = brokers.values().stream().filter(broker ->
                broker.status() != ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED).count();
        long offlineDirectories = brokers.values().stream()
                .filter(broker -> broker.status()
                        == ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.COLLECTED)
                .flatMap(broker -> broker.logDirectories().values().stream())
                .filter(ReplicaLogDirectoryEvidence.LogDirectory::offline)
                .count();
        if (anyCollected) {
            if (failedBrokers == 0 && offlineDirectories == 0) {
                return ReplicaLogDirectoryEvidence.collected(observedAt, brokers);
            }
            String detail = "Partial log-directory collection: failedBrokers=" + failedBrokers
                    + ", offlineDirectories=" + offlineDirectories;
            return ReplicaLogDirectoryEvidence.partial(observedAt, brokers, detail);
        }
        boolean allUnsupported = brokers.values().stream().allMatch(broker ->
                broker.status() == ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.UNSUPPORTED);
        if (allUnsupported) {
            return ReplicaLogDirectoryEvidence.unsupported(observedAt,
                    "DescribeLogDirs is not supported by the broker or client");
        }
        boolean allUnavailable = brokers.values().stream().allMatch(broker ->
                broker.status() == ReplicaLogDirectoryEvidence.BrokerLogDirectory.Status.UNAVAILABLE);
        if (allUnavailable) {
            return ReplicaLogDirectoryEvidence.unavailable(observedAt,
                    "Log directories were unavailable for every broker");
        }
        String detail = brokers.values().stream()
                .map(broker -> "broker " + broker.brokerId() + ": " + broker.detail())
                .sorted().collect(java.util.stream.Collectors.joining("; "));
        return ReplicaLogDirectoryEvidence.error(observedAt,
                "Log-directory collection failed: " + detail);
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
        return toSnapshot(clusterId, observedAt, nodes, descriptions, featureMetadataEvidence,
                metadataQuorumEvidence,
                ReassignmentEvidence.unavailable(observedAt,
                        "Partition reassignment evidence was not supplied to the snapshot mapper"),
                ReplicaLogDirectoryEvidence.unavailable(observedAt,
                        "Log-directory evidence was not supplied to the snapshot mapper"));
    }

    static ClusterMetadataSnapshot toSnapshot(
            String clusterId,
            Instant observedAt,
            Collection<Node> nodes,
            Map<String, TopicDescription> descriptions,
            FeatureMetadataEvidence featureMetadataEvidence,
            MetadataQuorumEvidence metadataQuorumEvidence,
            ReassignmentEvidence reassignmentEvidence,
            ReplicaLogDirectoryEvidence logDirectoryEvidence) {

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
                featureMetadataEvidence, metadataQuorumEvidence,
                reassignmentEvidence, logDirectoryEvidence);
    }
}
