package com.recoveryguard.observer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.recoveryguard.benchmark.BenchmarkStatistics;
import com.recoveryguard.engine.ExitCodes;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.QuorumReplicaEvidence;
import com.recoveryguard.persistence.SQLiteEvidenceStore;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Repeatable synthetic benchmark harness for the Observer collection and SQLite
 * persistence path. It uses an in-process AdminApi fixture and never connects
 * to Kafka. It is not a substitute for a real Kafka/Lab workload benchmark.
 */
public final class ObserverBenchmarkMain {
    private static final String PRODUCT_VERSION = "0.1.0-SNAPSHOT";
    private static final String BENCHMARK_KIND = "observer-synthetic-metadata-benchmark";
    private static final int MAX_OBSERVATIONS = 200;
    private static final int MAX_BROKERS = 32;
    private static final int MAX_TOPICS = 100;
    private static final int MAX_PARTITIONS_PER_TOPIC = 500;
    private static final int MAX_TOTAL_PARTITIONS = 5_000;

    private ObserverBenchmarkMain() { }

    public static void main(String[] args) {
        int exit = run(args, System.out, System.err);
        if (exit != 0) System.exit(exit);
    }

    static int run(String[] args, PrintStream output, PrintStream error) {
        Options options;
        try {
            options = parse(args);
        } catch (IllegalArgumentException exception) {
            error.println("Benchmark argument error: " + exception.getMessage());
            return ExitCodes.INVALID_INPUT;
        }
        if (options.help()) {
            usage(output);
            return 0;
        }
        try {
            Path outputDir = options.outputDir().toAbsolutePath().normalize();
            Files.createDirectories(outputDir.resolve("raw"));
            ObjectMapper mapper = new ObjectMapper().findAndRegisterModules()
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
            Instant startedAt = Instant.now();
            long hostProcessCpuStart = processCpuTimeNanos();
            List<RepetitionResult> repetitions = new ArrayList<>();
            for (int repetition = 0; repetition < options.repetitions(); repetition++) {
                RepetitionResult result = runRepetition(options, mapper,
                        outputDir.resolve("raw"), repetition);
                repetitions.add(result);
                mapper.writerWithDefaultPrettyPrinter().writeValue(
                        outputDir.resolve("raw").resolve("repetition-" + repetition + ".json").toFile(),
                        result);
            }
            List<ConcurrencyResult> concurrency = runConcurrency(options, outputDir);
            long processCpuNanos = Math.max(0, processCpuTimeNanos() - hostProcessCpuStart);
            Summary summary = summarize(options, repetitions, concurrency, processCpuNanos,
                    startedAt, Instant.now());
            mapper.writerWithDefaultPrettyPrinter().writeValue(
                    outputDir.resolve("summary.json").toFile(), summary);
            Files.writeString(outputDir.resolve("summary.md"), markdown(summary));
            output.println("Benchmark kind: " + BENCHMARK_KIND);
            output.println("Profile: " + options.profile());
            output.println("Output directory: " + outputDir);
            output.println("Summary: " + outputDir.resolve("summary.json"));
            output.println("Raw JSON: " + outputDir.resolve("raw"));
            output.println("Limitations: synthetic in-process AdminApi fixture; no Kafka network or Lab workload.");
            return 0;
        } catch (Exception exception) {
            error.println("Benchmark failed: " + exception.getClass().getSimpleName()
                    + ": " + exception.getMessage());
            return ExitCodes.EXECUTION_ERROR;
        }
    }

    private static RepetitionResult runRepetition(Options options, ObjectMapper mapper,
                                                   Path rawDir, int repetition) throws Exception {
        Path database = rawDir.resolve("repetition-" + repetition + ".db");
        Files.deleteIfExists(database);
        Files.deleteIfExists(Path.of(database + "-wal"));
        Files.deleteIfExists(Path.of(database + "-shm"));
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, PRODUCT_VERSION);
        store.initialize();
        UUID captureId = UUID.randomUUID();
        AtomicLong adminRequests = new AtomicLong();
        KafkaMetadataSnapshotCollector collector = new KafkaMetadataSnapshotCollector(
                properties -> new SyntheticAdmin(options, adminRequests, List.of()));
        List<Double> pollDurations = new ArrayList<>();
        List<Double> payloadBytes = new ArrayList<>();
        List<Double> adminRequestsPerPoll = new ArrayList<>();
        List<Double> heapAfterPoll = new ArrayList<>();
        Runtime runtime = Runtime.getRuntime();
        long dbBytesBefore = databaseBytes(database);
        UUID investigationId = null;
        int successfulObservations = 0;
        long startedNanos = System.nanoTime();
        for (int index = 0; index < options.observations(); index++) {
            long beforeRequests = adminRequests.get();
            long pollStart = System.nanoTime();
            KafkaMetadataSnapshotCollector.PollCollectionResult poll =
                    collector.collectWithEvidence(properties(), options.timeoutMs(), index);
            pollDurations.add((System.nanoTime() - pollStart) / 1_000_000.0);
            adminRequestsPerPoll.add((double) (adminRequests.get() - beforeRequests));
            store.appendPollAttempt(captureId, poll.attempt());
            if (poll.snapshot() != null) {
                if (investigationId == null) {
                    investigationId = store.createInvestigation(captureId, options.observations(),
                            poll.snapshot().clusterId(), poll.snapshot().observedAt());
                }
                store.appendObservation(investigationId, successfulObservations++, poll.snapshot());
                payloadBytes.add((double) mapper.writeValueAsBytes(poll.snapshot()).length);
            }
            heapAfterPoll.add((double) (runtime.totalMemory() - runtime.freeMemory()));
        }
        long elapsedNanos = System.nanoTime() - startedNanos;
        long dbBytesAfter = databaseBytes(database);
        long rawDbBytes = Files.exists(database) ? Files.size(database) : 0;
        long evidenceSizePerObservation = successfulObservations == 0 ? 0
                : Math.round((double) (dbBytesAfter - dbBytesBefore) / successfulObservations);
        return new RepetitionResult(repetition, options.profile(),
                options.brokers(), options.topics(), options.partitionsPerTopic(),
                options.observations(), successfulObservations,
                elapsedNanos / 1_000_000.0,
                BenchmarkStatistics.summarize(pollDurations),
                BenchmarkStatistics.summarize(payloadBytes),
                BenchmarkStatistics.summarize(adminRequestsPerPoll),
                BenchmarkStatistics.summarize(heapAfterPoll),
                dbBytesBefore, dbBytesAfter, rawDbBytes, evidenceSizePerObservation,
                store.loadPollAttempts(captureId).stream()
                        .collect(java.util.stream.Collectors.groupingBy(
                                attempt -> attempt.status().name(),
                                LinkedHashMap::new, java.util.stream.Collectors.counting())),
                investigationId == null ? null : investigationId.toString());
    }

    private static List<ConcurrencyResult> runConcurrency(Options options, Path outputDir) throws Exception {
        List<ConcurrencyResult> results = new ArrayList<>();
        for (int threads : options.concurrencyLevels()) {
            Path database = outputDir.resolve("concurrency-" + threads + ".db");
            Files.deleteIfExists(database);
            Files.deleteIfExists(Path.of(database + "-wal"));
            Files.deleteIfExists(Path.of(database + "-shm"));
            SQLiteEvidenceStore setup = new SQLiteEvidenceStore(database, PRODUCT_VERSION);
            setup.initialize();
            KafkaMetadataSnapshotCollector snapshotCollector = new KafkaMetadataSnapshotCollector(
                    properties -> new SyntheticAdmin(options, new AtomicLong(), List.of()));
            ClusterMetadataSnapshot snapshot = snapshotCollector.collectWithEvidence(
                    properties(), options.timeoutMs(), 0).snapshot();
            if (snapshot == null) throw new IllegalStateException("Synthetic collector produced no snapshot");
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            List<Double> durations = new CopyOnWriteArrayList<>();
            List<Throwable> failures = new CopyOnWriteArrayList<>();
            List<SQLiteEvidenceStore> threadStores = new ArrayList<>();
            for (int thread = 0; thread < threads; thread++) {
                SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, PRODUCT_VERSION);
                store.initialize();
                threadStores.add(store);
            }
            for (int thread = 0; thread < threads; thread++) {
                final int threadId = thread;
                final SQLiteEvidenceStore store = threadStores.get(threadId);
                executor.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        for (int item = 0; item < options.investigationsPerThread(); item++) {
                            long begin = System.nanoTime();
                            UUID investigation = store.createInvestigation("cluster-benchmark",
                                    Instant.now());
                            for (int observation = 0; observation < Math.min(2, options.observations()); observation++) {
                                store.appendObservation(investigation, observation, snapshot);
                            }
                            durations.add((System.nanoTime() - begin) / 1_000_000.0);
                        }
                    } catch (Throwable failure) {
                        failures.add(failure);
                    }
                });
            }
            ready.await(30, TimeUnit.SECONDS);
            start.countDown();
            executor.shutdown();
            if (!executor.awaitTermination(120, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                throw new IllegalStateException("Concurrency benchmark timed out");
            }
            results.add(new ConcurrencyResult(threads, options.investigationsPerThread(),
                    options.investigationsPerThread() * threads,
                    failures.size(), BenchmarkStatistics.summarize(durations),
                    failures.stream().map(failure -> failure.getClass().getSimpleName()
                            + ": " + String.valueOf(failure.getMessage())).distinct().sorted().toList()));
        }
        return results;
    }

    private static Summary summarize(Options options, List<RepetitionResult> repetitions,
                                     List<ConcurrencyResult> concurrency, long processCpuNanos,
                                     Instant startedAt, Instant completedAt) {
        List<Double> allPolls = new ArrayList<>();
        List<Double> allPayloads = new ArrayList<>();
        List<Double> allRequests = new ArrayList<>();
        List<Double> allHeap = new ArrayList<>();
        List<Double> dbGrowth = new ArrayList<>();
        for (RepetitionResult result : repetitions) {
            allPolls.add(result.pollDurationMs().p50());
            allPayloads.add(result.snapshotPayloadBytes().max());
            allRequests.add(result.adminRequestsPerPoll().max());
            allHeap.add(result.heapUsedAfterPollBytes().max());
            dbGrowth.add((double) result.evidenceBytesPerObservation());
        }
        int observedConcurrency = concurrency.stream()
                .filter(level -> level.failures() == 0)
                .mapToInt(ConcurrencyResult::threads).max().orElse(0);
        return new Summary(
                BENCHMARK_KIND, PRODUCT_VERSION, options.profile(), startedAt, completedAt,
                options.brokers(), options.topics(), options.partitionsPerTopic(), options.observations(),
                options.repetitions(),
                new HostInfo(System.getProperty("os.name"), System.getProperty("os.arch"),
                        System.getProperty("os.version"), Runtime.getRuntime().availableProcessors(),
                        System.getProperty("java.version"), System.getProperty("java.vendor"),
                        Runtime.getRuntime().maxMemory()),
                BenchmarkStatistics.summarize(allPolls),
                BenchmarkStatistics.summarize(allPayloads),
                BenchmarkStatistics.summarize(allRequests),
                BenchmarkStatistics.summarize(allHeap),
                BenchmarkStatistics.summarize(dbGrowth),
                processCpuNanos / 1_000_000.0,
                concurrency,
                observedConcurrency,
                List.of(
                        "Synthetic in-process AdminApi fixture: no Kafka network transport, broker CPU, replication, disk log, or consumer workload is measured.",
                        "Feature metadata is not available from the synthetic fixture, so synthetic polls are marked partial while all other metadata is collected.",
                        "Heap and CPU readings are process-level observations from this single run and vary by JVM, host load, and GC.",
                        "This harness does not measure Lab producer throughput, latency percentiles, broker resource use, replication lag, or recovery time.",
                        "Do not publish these synthetic results as Kafka cluster capacity or production scale guarantees."));
    }

    private static String markdown(Summary summary) {
        StringBuilder out = new StringBuilder();
        out.append("# Observer synthetic benchmark summary\n\n");
        out.append("**Kind:** ").append(summary.kind()).append("  \n");
        out.append("**Profile:** ").append(summary.profile()).append("  \n");
        out.append("**Host:** ").append(summary.host().os()).append(' ')
                .append(summary.host().osVersion()).append(", ")
                .append(summary.host().architecture()).append(", ")
                .append(summary.host().availableProcessors()).append(" CPUs, Java ")
                .append(summary.host().javaVersion()).append("  \n");
        out.append("**Workload:** brokers=").append(summary.brokers())
                .append(", topics=").append(summary.topics())
                .append(", partitionsPerTopic=").append(summary.partitionsPerTopic())
                .append(", observations=").append(summary.observations())
                .append(", repetitions=").append(summary.repetitions()).append("\n\n");
        out.append("| Metric | n | min | p50 | p95 | p99 | max | mean |\n");
        out.append("|---|---:|---:|---:|---:|---:|---:|---:|\n");
        row(out, "Poll duration (ms)", summary.pollDurationMs());
        row(out, "Snapshot payload (bytes)", summary.snapshotPayloadBytes());
        row(out, "Admin API calls/poll", summary.adminRequestsPerPoll());
        row(out, "Heap used after poll (bytes)", summary.heapUsedAfterPollBytes());
        row(out, "Evidence bytes/observation", summary.evidenceBytesPerObservation());
        out.append("\nProcess CPU time (ms): ").append(String.format(java.util.Locale.ROOT, "%.1f",
                summary.processCpuTimeMs())).append("\n\n");
        out.append("Concurrency (no-failure maximum observed): ")
                .append(summary.observedMaxNoFailureConcurrency()).append(" thread(s)\n\n");
        out.append("| Threads | Investigations/thread | Successes | Failures | p50 ms | p95 ms | p99 ms |\n");
        out.append("|---:|---:|---:|---:|---:|---:|---:|\n");
        for (ConcurrencyResult result : summary.concurrency()) {
            out.append("| ").append(result.threads()).append(" | ")
                    .append(result.investigationsPerThread()).append(" | ")
                    .append(result.successes()).append(" | ")
                    .append(result.failures()).append(" | ")
                    .append(String.format(java.util.Locale.ROOT, "%.1f", result.durationMs().p50())).append(" | ")
                    .append(String.format(java.util.Locale.ROOT, "%.1f", result.durationMs().p95())).append(" | ")
                    .append(String.format(java.util.Locale.ROOT, "%.1f", result.durationMs().p99())).append(" |\n");
        }
        out.append("\n## Limitations\n\n");
        for (String limitation : summary.limitations()) {
            out.append("- ").append(limitation).append('\n');
        }
        return out.toString();
    }

    private static void row(StringBuilder out, String label, BenchmarkStatistics.Summary value) {
        out.append("| ").append(label).append(" | ").append(value.count()).append(" | ")
                .append(number(value.min())).append(" | ").append(number(value.p50())).append(" | ")
                .append(number(value.p95())).append(" | ").append(number(value.p99())).append(" | ")
                .append(number(value.max())).append(" | ").append(number(value.mean())).append(" |\n");
    }

    private static String number(double value) {
        return String.format(java.util.Locale.ROOT, "%.1f", value);
    }

    private static long processCpuTimeNanos() {
        try {
            OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
            if (bean instanceof com.sun.management.OperatingSystemMXBean sun) {
                long time = sun.getProcessCpuTime();
                if (time >= 0) return time;
            }
        } catch (Throwable ignored) {
            // Fall back to thread CPU time below.
        }
        return ManagementFactory.getThreadMXBean().getCurrentThreadCpuTime();
    }

    private static long databaseBytes(Path database) throws Exception {
        long total = 0;
        for (String suffix : List.of("", "-wal", "-shm")) {
            Path path = Path.of(database + suffix);
            if (Files.exists(path)) total += Files.size(path);
        }
        return total;
    }

    private static Properties properties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "synthetic-benchmark:9092");
        return properties;
    }

    private static Options parse(String[] args) {
        Profile profile = Profile.SMALL;
        Path outputDir = Path.of("target/benchmarks/observer-synthetic");
        int observations = -1;
        int repetitions = 3;
        int brokers = -1;
        int topics = -1;
        int partitionsPerTopic = -1;
        int timeoutMs = 5_000;
        int investigationsPerThread = 1;
        List<Integer> concurrency = List.of(1, 2);
        boolean help = false;
        for (int index = 0; index < args.length; index++) {
            String option = args[index];
            switch (option) {
                case "--help" -> help = true;
                case "--profile" -> profile = Profile.valueOf(value(args, ++index, option).toUpperCase(java.util.Locale.ROOT));
                case "--output-dir" -> outputDir = Path.of(value(args, ++index, option));
                case "--observations" -> observations = integer(args, ++index, option);
                case "--repetitions" -> repetitions = integer(args, ++index, option);
                case "--brokers" -> brokers = integer(args, ++index, option);
                case "--topics" -> topics = integer(args, ++index, option);
                case "--partitions-per-topic" -> partitionsPerTopic = integer(args, ++index, option);
                case "--timeout-ms" -> timeoutMs = integer(args, ++index, option);
                case "--investigations-per-thread" -> investigationsPerThread = integer(args, ++index, option);
                case "--concurrency" -> concurrency = parseIntegerList(value(args, ++index, option), option);
                default -> throw new IllegalArgumentException("unknown option: " + option);
            }
        }
        if (help) {
            return new Options(profile, outputDir, observations, repetitions, brokers, topics,
                    partitionsPerTopic, timeoutMs, investigationsPerThread, concurrency, true);
        }
        if (observations < 0) observations = profile.defaultObservations;
        if (brokers < 0) brokers = profile.defaultBrokers;
        if (topics < 0) topics = profile.defaultTopics;
        if (partitionsPerTopic < 0) partitionsPerTopic = profile.defaultPartitionsPerTopic;
        if (observations < 2 || observations > MAX_OBSERVATIONS) {
            throw new IllegalArgumentException("--observations must be between 2 and " + MAX_OBSERVATIONS);
        }
        if (repetitions < 1 || repetitions > 20) {
            throw new IllegalArgumentException("--repetitions must be between 1 and 20");
        }
        if (brokers < 1 || brokers > MAX_BROKERS) {
            throw new IllegalArgumentException("--brokers must be between 1 and " + MAX_BROKERS);
        }
        if (topics < 1 || topics > MAX_TOPICS) {
            throw new IllegalArgumentException("--topics must be between 1 and " + MAX_TOPICS);
        }
        if (partitionsPerTopic < 1 || partitionsPerTopic > MAX_PARTITIONS_PER_TOPIC
                || topics * partitionsPerTopic > MAX_TOTAL_PARTITIONS) {
            throw new IllegalArgumentException("topic and partition counts exceed the benchmark bound of "
                    + MAX_TOTAL_PARTITIONS + " partitions");
        }
        if (timeoutMs < 100 || timeoutMs > 120_000) {
            throw new IllegalArgumentException("--timeout-ms must be between 100 and 120000");
        }
        if (investigationsPerThread < 1 || investigationsPerThread > 20) {
            throw new IllegalArgumentException("--investigations-per-thread must be between 1 and 20");
        }
        if (concurrency.isEmpty() || concurrency.stream().anyMatch(level -> level < 1 || level > 8)) {
            throw new IllegalArgumentException("--concurrency values must be between 1 and 8");
        }
        return new Options(profile, outputDir, observations, repetitions, brokers, topics,
                partitionsPerTopic, timeoutMs, investigationsPerThread,
                concurrency.stream().distinct().sorted().toList(), false);
    }

    private static List<Integer> parseIntegerList(String raw, String option) {
        List<Integer> values = new ArrayList<>();
        for (String part : raw.split(",")) {
            if (part.isBlank()) throw new IllegalArgumentException(option + " must be a comma-separated integer list");
            try {
                values.add(Integer.parseInt(part.trim()));
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException(option + " must be a comma-separated integer list");
            }
        }
        return List.copyOf(values);
    }

    private static int integer(String[] args, int index, String option) {
        try {
            return Integer.parseInt(value(args, index, option));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(option + " must be an integer");
        }
    }

    private static String value(String[] args, int index, String option) {
        if (index >= args.length || args[index].isBlank() || args[index].startsWith("--")) {
            throw new IllegalArgumentException("a value is required for " + option);
        }
        return args[index];
    }

    private static void usage(PrintStream output) {
        output.println("Usage: ObserverBenchmarkMain [options]");
        output.println("  --profile small|medium|stress   Workload profile (default: small)");
        output.println("  --output-dir <path>            Directory for raw and summary JSON");
        output.println("  --observations <2..200>        Polls per investigation");
        output.println("  --repetitions <1..20>          Independent repetitions");
        output.println("  --brokers <1..32>              Synthetic broker count");
        output.println("  --topics <1..100>              Synthetic topic count");
        output.println("  --partitions-per-topic <n>     Synthetic partitions per topic");
        output.println("  --timeout-ms <ms>              Admin request timeout");
        output.println("  --concurrency <list>           Comma-separated thread counts, e.g. 1,2,4");
        output.println("  --investigations-per-thread <n> Concurrent investigations per thread");
        output.println("This runs an in-process synthetic AdminApi fixture, not a real Kafka or Lab workload.");
    }

    enum Profile {
        SMALL(3, 2, 16, 5),
        MEDIUM(6, 10, 50, 10),
        STRESS(12, 50, 100, 5);

        final int defaultBrokers;
        final int defaultTopics;
        final int defaultPartitionsPerTopic;
        final int defaultObservations;

        Profile(int defaultBrokers, int defaultTopics, int defaultPartitionsPerTopic,
                int defaultObservations) {
            this.defaultBrokers = defaultBrokers;
            this.defaultTopics = defaultTopics;
            this.defaultPartitionsPerTopic = defaultPartitionsPerTopic;
            this.defaultObservations = defaultObservations;
        }
    }

    record Options(Profile profile, Path outputDir, int observations, int repetitions,
                   int brokers, int topics, int partitionsPerTopic, int timeoutMs,
                   int investigationsPerThread, List<Integer> concurrencyLevels, boolean help) { }

    record HostInfo(String os, String architecture, String osVersion, int availableProcessors,
                    String javaVersion, String javaVendor, long maxMemoryBytes) { }

    record RepetitionResult(int repetition, Profile profile, int brokers, int topics,
                            int partitionsPerTopic, int observations, int successfulObservations,
                            double elapsedMs,
                            BenchmarkStatistics.Summary pollDurationMs,
                            BenchmarkStatistics.Summary snapshotPayloadBytes,
                            BenchmarkStatistics.Summary adminRequestsPerPoll,
                            BenchmarkStatistics.Summary heapUsedAfterPollBytes,
                            long databaseBytesBefore, long databaseBytesAfter,
                            long rawDatabaseBytes, long evidenceBytesPerObservation,
                            Map<String, Long> pollStatusCounts,
                            String investigationId) { }

    record ConcurrencyResult(int threads, int investigationsPerThread, int successes,
                             int failures, BenchmarkStatistics.Summary durationMs,
                             List<String> failureDetails) { }

    record Summary(String kind, String productVersion, Profile profile, Instant startedAt,
                   Instant completedAt, int brokers, int topics, int partitionsPerTopic,
                   int observations, int repetitions, HostInfo host,
                   BenchmarkStatistics.Summary pollDurationMs,
                   BenchmarkStatistics.Summary snapshotPayloadBytes,
                   BenchmarkStatistics.Summary adminRequestsPerPoll,
                   BenchmarkStatistics.Summary heapUsedAfterPollBytes,
                   BenchmarkStatistics.Summary evidenceBytesPerObservation,
                   double processCpuTimeMs, List<ConcurrencyResult> concurrency,
                   int observedMaxNoFailureConcurrency, List<String> limitations) { }

    private static final class SyntheticAdmin implements KafkaMetadataSnapshotCollector.AdminApi {
        private final Options options;
        private final AtomicLong requests;
        private final List<String> ignored;
        private final List<Node> nodes;

        private SyntheticAdmin(Options options, AtomicLong requests, List<String> ignored) {
            this.options = options;
            this.requests = requests;
            this.ignored = ignored;
            List<Node> list = new ArrayList<>();
            for (int id = 1; id <= options.brokers(); id++) {
                list.add(new Node(id, "synthetic-broker-" + id, 9092,
                        "rack-" + (char) ('a' + ((id - 1) % 3))));
            }
            this.nodes = List.copyOf(list);
        }

        @Override public KafkaFuture<String> clusterId() {
            requests.incrementAndGet();
            return KafkaFuture.completedFuture("cluster-benchmark");
        }

        @Override public KafkaFuture<Collection<Node>> nodes() {
            requests.incrementAndGet();
            return KafkaFuture.completedFuture(nodes);
        }

        @Override public KafkaFuture<Set<String>> topicNames() {
            requests.incrementAndGet();
            Set<String> names = new java.util.TreeSet<>();
            for (int topic = 0; topic < options.topics(); topic++) {
                names.add("benchmark-topic-" + topic);
            }
            return KafkaFuture.completedFuture(names);
        }

        @Override public KafkaFuture<Map<String, TopicDescription>> topicDescriptions(Collection<String> names) {
            requests.incrementAndGet();
            Map<String, TopicDescription> descriptions = new LinkedHashMap<>();
            List<TopicPartitionInfo> partitions = new ArrayList<>();
            int brokerCount = options.brokers();
            for (int partition = 0; partition < options.partitionsPerTopic(); partition++) {
                List<Node> replicas = new ArrayList<>();
                for (int replica = 0; replica < Math.min(3, brokerCount); replica++) {
                    replicas.add(nodes.get((partition + replica) % brokerCount));
                }
                Node leader = replicas.get(0);
                List<Node> isr = new ArrayList<>(replicas);
                partitions.add(new TopicPartitionInfo(partition, leader, replicas, isr));
            }
            for (String name : names) {
                descriptions.put(name, new TopicDescription(name, false, partitions));
            }
            return KafkaFuture.completedFuture(descriptions);
        }

        @Override public KafkaFuture<org.apache.kafka.clients.admin.FeatureMetadata> featureMetadata() {
            requests.incrementAndGet();
            // Kafka's FeatureMetadata constructor is package-private. A null
            // response makes the collector record explicit feature failure,
            // while the remaining metadata sources still complete.
            return KafkaFuture.completedFuture(null);
        }

        @Override public KafkaFuture<MetadataQuorumEvidence> metadataQuorum(Instant observedAt) {
            requests.incrementAndGet();
            List<QuorumReplicaEvidence> voters = new ArrayList<>();
            for (int index = 0; index < Math.min(3, nodes.size()); index++) {
                int id = nodes.get(index).id();
                voters.add(new QuorumReplicaEvidence(id, "dir-" + id, 100L, 0L, null, null));
            }
            return KafkaFuture.completedFuture(new MetadataQuorumEvidence(
                    observedAt, MetadataQuorumEvidence.CollectionStatus.COLLECTED, 1, 1L, 100L,
                    voters, List.of(), null));
        }

        @Override public KafkaFuture<Map<TopicPartition, PartitionReassignment>> partitionReassignments() {
            requests.incrementAndGet();
            return KafkaFuture.completedFuture(Map.of());
        }

        @Override public Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirectoryDescriptions(
                Collection<Integer> brokerIds) {
            Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> result = new LinkedHashMap<>();
            for (Integer brokerId : brokerIds) {
                requests.incrementAndGet();
                Map<TopicPartition, ReplicaInfo> replicas = new LinkedHashMap<>();
                int limit = Math.min(8, options.topics() * options.partitionsPerTopic());
                for (int index = 0; index < limit; index++) {
                    int topic = index / options.partitionsPerTopic();
                    int partition = index % options.partitionsPerTopic();
                    if ((partition + brokerId) % options.brokers() < 3) {
                        replicas.put(new TopicPartition("benchmark-topic-" + topic, partition),
                                new ReplicaInfo(1_024L, 0L, false));
                    }
                }
                result.put(brokerId, KafkaFuture.completedFuture(Map.of(
                        "/var/lib/kafka/data", new LogDirDescription(null, replicas))));
            }
            return result;
        }

        @Override public void close(java.time.Duration timeout) { }
    }
}
