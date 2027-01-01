package com.recoveryguard.observer;

import com.recoveryguard.security.KafkaClientProperties;
import com.recoveryguard.security.SensitiveValueRedactor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.recoveryguard.engine.CheckResult;
import com.recoveryguard.engine.ExitCodes;
import com.recoveryguard.engine.RecordIntegrityEvidence;
import com.recoveryguard.engine.JsonRecordIntegrityEvidenceSource;
import com.recoveryguard.engine.LoadedRecordIntegrityEvidence;
import com.recoveryguard.engine.RecoveryEvidenceEvaluator;
import com.recoveryguard.engine.VerdictEngine;
import com.recoveryguard.engine.VerdictResult;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.ObservationGapAnalyzer;
import com.recoveryguard.evidence.ObservationGapPolicy;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationGapFinding;
import com.recoveryguard.evidence.RecoveryTimelineEntry;
import com.recoveryguard.evidence.RecoverySignal;
import com.recoveryguard.evidence.RecoveryTimelineReconstructor;
import com.recoveryguard.persistence.InvestigationMetadata;
import com.recoveryguard.persistence.InvestigationStatus;
import com.recoveryguard.persistence.SQLiteEvidenceStore;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Runs a bounded, read-only metadata capture and writes an evidence report.
 *
 * <p>This command uses Kafka Admin API only. It does not read records or
 * change Kafka state. Its report describes metadata observations only.</p>
 */
public final class RecoveryCaptureMain {
    private static final int DEFAULT_OBSERVATIONS = 5;
    private static final int DEFAULT_INTERVAL_MS = 1_000;
    private static final int DEFAULT_TIMEOUT_MS = 10_000;
    private static final int DEFAULT_DEADLINE_MS = 300_000;
    private static final int MAX_OBSERVATIONS = 200;
    private static final String PRODUCT_VERSION = "0.1.0-SNAPSHOT";

    private RecoveryCaptureMain() {
    }

    public static void main(String[] args) {
        int exitCode = run(args, System.out, System.err);
        if (exitCode != 0 && !Boolean.getBoolean("recoveryguard.suppressSystemExit")) {
            System.exit(exitCode);
        }
    }

    static int run(String[] args, java.io.PrintStream output, java.io.PrintStream error) {
        Options options;
        try {
            options = parse(args);
            if (options.help()) {
                usage(output);
                return 0;
            }
            if (options.evaluateInvestigationId() != null) {
                return evaluateStoredEvidence(options, output, error);
            }
        } catch (IllegalArgumentException exception) {
            error.println("Argument error: " + SensitiveValueRedactor.redactText(exception.getMessage()));
            usage(error);
            return ExitCodes.INVALID_INPUT;
        }

        Properties properties;
        try {
            properties = KafkaClientProperties.resolveForCapture(
                    options.clientConfig(), System::getenv, options.bootstrapServers());
        } catch (IllegalArgumentException exception) {
            error.println("Invalid Kafka client config: "
                    + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.INVALID_INPUT;
        }

        UUID captureId = null;
        SQLiteEvidenceStore store = null;
        UUID investigationId = null;
        int lastPersistedAttemptIndex = -1;
        try (CaptureLock ignored = CaptureLock.acquire(options.database())) {
            store = new SQLiteEvidenceStore(options.database(), PRODUCT_VERSION);
            store.initialize();
            store.recoverInterruptedInvestigations();
            store.appendAuditEvent(com.recoveryguard.security.EvidenceAccessControl.actorFromEnvironment(),
                    com.recoveryguard.persistence.AuditEvent.AuditAction.CONFIG_CHANGE,
                    "capture", null,
                    com.recoveryguard.persistence.AuditEvent.AuditOutcome.SUCCESS,
                    options.clientConfig() == null
                            ? "Capture started with CLI bootstrap and no client config file"
                            : "Capture started with client config using validated secret indirection");

            KafkaMetadataSnapshotCollector collector = new KafkaMetadataSnapshotCollector();
            captureId = UUID.randomUUID();
            long deadlineNanos = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(options.deadlineMs());
            int successfulSnapshots = 0;
            for (int index = 0; index < options.observations(); index++) {
                if (index > 0 && options.intervalMs() > 0) {
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos > 0) {
                        TimeUnit.NANOSECONDS.sleep(Math.min(
                                TimeUnit.MILLISECONDS.toNanos(options.intervalMs()), remainingNanos));
                    }
                }
                if (System.nanoTime() >= deadlineNanos) {
                    lastPersistedAttemptIndex = appendDeadlineSkippedPolls(
                            store, captureId, index, options.observations());
                    break;
                }
                KafkaMetadataSnapshotCollector.PollCollectionResult poll =
                        collector.collectWithEvidence(properties, options.timeoutMs(), index, deadlineNanos);
                store.appendPollAttempt(captureId, poll.attempt());
                lastPersistedAttemptIndex = index;
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Interrupted poll attempt was retained");
                }
                if (poll.snapshot() != null) {
                    if (investigationId == null) {
                        investigationId = store.createInvestigation(
                                captureId, options.observations(),
                                poll.snapshot().clusterId(), poll.snapshot().observedAt());
                    }
                    store.appendObservation(investigationId, successfulSnapshots++, poll.snapshot());
                }
            }
            List<ObservationPollAttempt> pollAttempts = store.loadPollAttempts(captureId);
            if (investigationId == null) {
                error.println("No Kafka metadata snapshot was collected. Poll evidence retained. capture.id="
                        + captureId);
                return ExitCodes.INCONCLUSIVE;
            }

            List<ClusterMetadataSnapshot> snapshots = store.loadObservations(investigationId);
            RecoveryTimeline timeline = new RecoveryTimelineReconstructor().reconstruct(snapshots);
            store.persistTimeline(investigationId, timeline);
            store.verifyIntegrity(investigationId);
            store.completeInvestigation(investigationId, Instant.now());

            InvestigationMetadata metadata = store.findInvestigation(investigationId);
            LoadedRecordIntegrityEvidence recordEvidence = options.recordEvidence() == null
                    ? null
                    : new JsonRecordIntegrityEvidenceSource().load(options.recordEvidence());
            if (recordEvidence != null) {
                validateRecordEvidence(recordEvidence.evidence(), options.expectedRunId(),
                        metadata.clusterId(), snapshots);
            }
            ObservationGapPolicy gapPolicy = new ObservationGapPolicy(
                    options.intervalMs() > 0 ? Duration.ofMillis(options.intervalMs()) : null,
                    options.maxSampleAgeMs() > 0 ? Duration.ofMillis(options.maxSampleAgeMs()) : null);
            Instant evaluatedAt = Instant.now();
            List<ObservationGapFinding> gapFindings =
                    ObservationGapAnalyzer.analyze(pollAttempts, gapPolicy, evaluatedAt);
            List<CheckResult> checks = new RecoveryEvidenceEvaluator().evaluateWithObservationAttempts(
                    investigationId.toString(),
                    metadata.clusterId(),
                    metadata.status() == InvestigationStatus.COMPLETED,
                    true,
                    options.observations(),
                    snapshots,
                    timeline,
                    recordEvidence,
                    pollAttempts,
                    gapPolicy,
                    evaluatedAt);
            VerdictResult validation = VerdictEngine.decide(checks);
            Report report = createReport(captureId, metadata, snapshots, timeline, validation,
                    pollAttempts, gapFindings);
            ObjectMapper mapper = new ObjectMapper().findAndRegisterModules()
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
            String json = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(report);
            try {
                ReportSchemaValidator.validate(json);
            } catch (IOException schemaFailure) {
                throw new IllegalStateException("Generated report failed schema validation", schemaFailure);
            }
            printSummary(error, report);
            if (options.metrics() != null) {
                writeTelemetry(options.metrics(), CaptureTelemetry.from(PRODUCT_VERSION,
                        captureId, metadata, pollAttempts, gapFindings, validation,
                        options.database()), mapper);
            }
            if (options.report() == null) {
                output.println(json);
            } else {
                writeReportFile(options.report(), json);
                output.println("Evidence report written: " + options.report());
                output.println("investigation.id=" + investigationId);
                output.println("status=COMPLETED");
                output.println("recovery.verdict=" + validation.verdict());
                output.println("data.integrity.verdict=" + validation.dataIntegrityVerdict());
            }
            return ExitCodes.from(validation);
        } catch (InterruptedException exception) {
            if (store != null && captureId != null
                    && lastPersistedAttemptIndex + 1 < options.observations()) {
                Instant interruptedAt = Instant.now();
                String detail = "Capture was interrupted before the next scheduled poll.";
                try {
                    store.appendPollAttempt(captureId, new ObservationPollAttempt(
                            lastPersistedAttemptIndex + 1, interruptedAt, interruptedAt,
                            ObservationPollAttempt.Status.FAILED, null,
                            List.of(new com.recoveryguard.evidence.ObservationSourceResult(
                                    "poll-scheduler",
                                    com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED,
                                    null, detail)), null, detail));
                } catch (RuntimeException persistenceFailure) {
                    error.println("Could not retain the interrupted poll: " + SensitiveValueRedactor.redactText(persistenceFailure.getMessage()));
                }
            }
            if (store != null && investigationId != null) {
                try { store.interruptInvestigation(investigationId); }
                catch (RuntimeException persistenceFailure) {
                    error.println("Could not mark the active investigation interrupted: "
                            + SensitiveValueRedactor.redactText(persistenceFailure.getMessage()));
                }
            }
            Thread.currentThread().interrupt();
            error.println("Metadata capture was interrupted. The active investigation remains incomplete; the interrupted poll evidence was retained."
                    + (captureId == null ? "" : " capture.id=" + captureId));
            return ExitCodes.EXECUTION_ERROR;
        } catch (IllegalArgumentException exception) {
            error.println("Invalid evidence or input: " + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.INVALID_INPUT;
        } catch (IOException exception) {
            error.println("Invalid evidence input: " + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.INVALID_INPUT;
        } catch (Exception exception) {
            Throwable cause = exception.getCause() == null ? exception : exception.getCause();
            error.println("Metadata capture failed: "
                    + cause.getClass().getSimpleName() + ": " + SensitiveValueRedactor.redactText(cause.getMessage())
                    + (captureId == null ? "" : " capture.id=" + captureId));
            return ExitCodes.EXECUTION_ERROR;
        }
    }

    private static int evaluateStoredEvidence(Options options, java.io.PrintStream output,
                                               java.io.PrintStream error) {
        try (CaptureLock ignored = CaptureLock.acquire(options.database())) {
            SQLiteEvidenceStore store = new SQLiteEvidenceStore(options.database(), PRODUCT_VERSION);
            store.initialize();
            InvestigationMetadata metadata = store.findInvestigation(options.evaluateInvestigationId());
            if (metadata.status() != InvestigationStatus.COMPLETED) {
                throw new IllegalArgumentException("only completed investigations can be evaluated");
            }
            if (metadata.captureId() != null
                    && !metadata.captureId().equals(options.captureIdInput())) {
                throw new IllegalArgumentException(
                        "capture ID is not bound to the selected investigation");
            }
            if (metadata.schemaVersion() != SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION) {
                throw new IllegalArgumentException("unsupported Product evidence schema version: "
                        + metadata.schemaVersion());
            }
            store.appendAuditEvent(com.recoveryguard.security.EvidenceAccessControl.actorFromEnvironment(),
                    com.recoveryguard.persistence.AuditEvent.AuditAction.ACCESS,
                    "investigation", metadata.investigationId().toString(),
                    com.recoveryguard.persistence.AuditEvent.AuditOutcome.SUCCESS,
                    "Evaluated stored evidence");
            List<ClusterMetadataSnapshot> snapshots = store.loadObservations(metadata.investigationId());
            if (snapshots.size() < 2) {
                throw new IllegalArgumentException("evidence bundle must contain at least two observations");
            }
            RecoveryTimeline timeline = store.loadTimeline(metadata.investigationId());
            List<ObservationPollAttempt> attempts = store.loadPollAttempts(options.captureIdInput());
            if (attempts.isEmpty()) {
                throw new IllegalArgumentException("capture ID has no poll-attempt evidence in this database");
            }
            int expectedObservationCount = metadata.requestedObservationCount() == null
                    ? attempts.size()
                    : metadata.requestedObservationCount();
            LoadedRecordIntegrityEvidence recordEvidence = options.recordEvidence() == null ? null
                    : new JsonRecordIntegrityEvidenceSource().load(options.recordEvidence());
            if (recordEvidence != null) {
                validateRecordEvidence(recordEvidence.evidence(), options.expectedRunId(),
                        metadata.clusterId(), snapshots);
            }
            ObservationGapPolicy policy = new ObservationGapPolicy(
                    options.intervalMs() > 0 ? Duration.ofMillis(options.intervalMs()) : null,
                    options.maxSampleAgeMs() > 0 ? Duration.ofMillis(options.maxSampleAgeMs()) : null);
            Instant evaluatedAt = Instant.now();
            List<ObservationGapFinding> gaps = ObservationGapAnalyzer.analyze(attempts, policy, evaluatedAt);
            List<CheckResult> checks = new RecoveryEvidenceEvaluator().evaluateWithObservationAttempts(
                    metadata.investigationId().toString(), metadata.clusterId(), true, true,
                    expectedObservationCount, snapshots, timeline, recordEvidence, attempts, policy, evaluatedAt);
            VerdictResult validation = VerdictEngine.decide(checks);
            Report report = createReport(options.captureIdInput(), metadata, snapshots, timeline,
                    validation, attempts, gaps);
            String json = new ObjectMapper().findAndRegisterModules()
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                    .writerWithDefaultPrettyPrinter().writeValueAsString(report);
            try {
                ReportSchemaValidator.validate(json);
            } catch (IOException schemaFailure) {
                throw new IllegalStateException("Generated report failed schema validation", schemaFailure);
            }
            printSummary(error, report);
            if (options.metrics() != null) {
                writeTelemetry(options.metrics(), CaptureTelemetry.from(PRODUCT_VERSION,
                        options.captureIdInput(), metadata, attempts, gaps, validation,
                        options.database()),
                        new ObjectMapper().findAndRegisterModules()
                                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS));
            }
            if (options.report() == null) {
                output.println(json);
            } else {
                writeReportFile(options.report(), json);
                output.println("Final report written: " + options.report());
            }
            return ExitCodes.from(validation);
        } catch (IllegalArgumentException exception) {
            error.println("Invalid evidence or input: " + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.INVALID_INPUT;
        } catch (IOException exception) {
            error.println("Invalid evidence input: " + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.INVALID_INPUT;
        } catch (com.recoveryguard.persistence.PersistenceException exception) {
            if (isInvalidStoredEvidence(exception)) {
                error.println("Invalid stored evidence: " + SensitiveValueRedactor.redactText(exception.getMessage()));
                return ExitCodes.INVALID_INPUT;
            }
            error.println("Final evaluation failed: " + exception.getClass().getSimpleName()
                    + ": " + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.EXECUTION_ERROR;
        } catch (Exception exception) {
            error.println("Final evaluation failed: " + exception.getClass().getSimpleName()
                    + ": " + SensitiveValueRedactor.redactText(exception.getMessage()));
            return ExitCodes.EXECUTION_ERROR;
        }
    }

    private static boolean isInvalidStoredEvidence(
            com.recoveryguard.persistence.PersistenceException exception) {
        String message = SensitiveValueRedactor.redactText(exception.getMessage());
        return message != null && (
                message.equals("Investigation was not found")
                || message.startsWith("Evidence integrity check failed in ")
                || message.equals("Poll attempt evidence integrity check failed")
                || message.equals("Poll attempt index does not match its payload")
                || message.equals("Timeline refers to a missing observation")
                || message.equals("Timeline entry does not match a stored observation"));
    }

    static void validateRecordEvidence(
            RecordIntegrityEvidence evidence, String expectedRunId,
            String expectedClusterId, List<ClusterMetadataSnapshot> snapshots) {
        if (!expectedRunId.equals(evidence.runId())) {
            throw new IllegalArgumentException("record evidence runId does not match --expected-run-id");
        }
        if (!expectedClusterId.equals(evidence.clusterId())) {
            throw new IllegalArgumentException("record evidence clusterId does not match the investigation");
        }
        if (evidence.producerAcknowledgements().sourceId()
                .equals(evidence.postRecoveryReadback().sourceId())) {
            throw new IllegalArgumentException("producer and readback source IDs must be different");
        }
        java.util.Set<String> metadataTopics = snapshots.stream()
                .flatMap(snapshot -> snapshot.partitions().keySet().stream())
                .map(com.recoveryguard.evidence.PartitionRef::topic)
                .collect(java.util.stream.Collectors.toSet());
        java.util.Set<String> evidenceTopics = new java.util.HashSet<>();
        evidence.producerAcknowledgements().outcomes().stream()
                .filter(outcome -> outcome.outcome() == RecordIntegrityEvidence.ProducerOutcome.ACKNOWLEDGED)
                .map(RecordIntegrityEvidence.ProducerRecordOutcome::topic)
                .forEach(evidenceTopics::add);
        evidence.postRecoveryReadback().records().stream()
                .map(RecordIntegrityEvidence.ObservedRecord::topic).forEach(evidenceTopics::add);
        if (evidenceTopics.size() > 1) {
            throw new IllegalArgumentException("record evidence topic scope does not match the single-topic validation contract");
        }
        if (!metadataTopics.containsAll(evidenceTopics)) {
            throw new IllegalArgumentException("record evidence topic is outside the captured investigation scope");
        }
    }

    private static void writeTelemetry(Path metricsPath, CaptureTelemetry telemetry,
                                       ObjectMapper mapper) {
        try {
            Path target = metricsPath.toAbsolutePath().normalize();
            Path parent = target.getParent();
            if (parent != null) Files.createDirectories(parent);
            mapper.writerWithDefaultPrettyPrinter().writeValue(target.toFile(), telemetry);
        } catch (IOException exception) {
            throw new IllegalStateException("Could not write telemetry file: " + metricsPath, exception);
        }
    }

    private static void writeReportFile(Path reportPath, String json) {
        try {
            Path parent = reportPath.toAbsolutePath().normalize().getParent();
            if (parent != null) Files.createDirectories(parent);
            Files.writeString(reportPath, json + System.lineSeparator());
        } catch (IOException exception) {
            throw new IllegalStateException("Could not write final report: " + reportPath, exception);
        }
    }

    private static void printSummary(java.io.PrintStream output, Report report) {
        output.println("RecoveryGuard investigation: " + report.investigationId());
        output.println("Cluster: " + report.clusterId());
        output.println("Recovery verdict: " + report.recoveryVerdict());
        output.println("Data-integrity verdict: " + report.integrityVerdict());
        output.println("Checks: " + report.checks().size());
        output.println("Limitations: " + report.limitations().size());
        output.println("Exit code: " + ExitCodes.from(report.validation()));
    }

    static int appendDeadlineSkippedPolls(
            SQLiteEvidenceStore store, UUID captureId, int firstSkippedIndex, int observationCount) {
        String detail = "Poll was not started because the overall investigation deadline expired.";
        for (int index = firstSkippedIndex; index < observationCount; index++) {
            Instant skippedAt = Instant.now();
            ObservationPollAttempt skipped = new ObservationPollAttempt(
                    index, skippedAt, skippedAt, ObservationPollAttempt.Status.FAILED,
                    null, List.of(new com.recoveryguard.evidence.ObservationSourceResult(
                            "poll-scheduler",
                            com.recoveryguard.evidence.ObservationSourceResult.Status.FAILED,
                            null, detail)), null, detail);
            store.appendPollAttempt(captureId, skipped);
        }
        return observationCount - 1;
    }

    private static Report createReport(
            UUID captureId,
            InvestigationMetadata metadata,
            List<ClusterMetadataSnapshot> snapshots,
            RecoveryTimeline timeline,
            VerdictResult validation,
            List<ObservationPollAttempt> pollAttempts,
            List<ObservationGapFinding> gapFindings) {
        Map<RecoverySignal, Long> signalCounts = new EnumMap<>(RecoverySignal.class);
        for (RecoverySignal signal : RecoverySignal.values()) {
            signalCounts.put(signal, 0L);
        }
        for (RecoveryTimelineEntry entry : timeline.entries()) {
            if (entry.event() != null) {
                signalCounts.compute(entry.event().signal(), (signal, count) -> count + 1);
            }
        }

        ClusterMetadataSnapshot first = snapshots.get(0);
        ClusterMetadataSnapshot last = snapshots.get(snapshots.size() - 1);
        List<TimelineItem> timelineItems = timeline.entries().stream()
                .map(entry -> new TimelineItem(
                        entry.sequence(),
                        entry.observationIndex(),
                        entry.observedAt(),
                        entry.type().name(),
                        entry.orderingConfidence().name(),
                        entry.event() == null ? null : entry.event().signal().name(),
                        entry.snapshot() == null ? List.of()
                                : entry.snapshot().brokerIds().stream().sorted().toList(),
                        entry.event() == null ? List.of()
                                : entry.event().affectedBrokerIds().stream().sorted().toList(),
                        entry.event() == null ? List.of()
                                : entry.event().affectedPartitions().stream()
                                        .sorted(java.util.Comparator.comparing(
                                                com.recoveryguard.evidence.PartitionRef::topic)
                                                .thenComparingInt(
                                                com.recoveryguard.evidence.PartitionRef::partition))
                                        .map(partition -> partition.topic() + "-" + partition.partition())
                                        .toList()
                ))
                .toList();

        List<String> topics = snapshots.stream()
                .flatMap(snapshot -> snapshot.partitions().keySet().stream())
                .map(com.recoveryguard.evidence.PartitionRef::topic).distinct().sorted().toList();
        List<String> evidenceReferences = validation.checkEvaluations().stream()
                .flatMap(check -> check.evidenceRefs().stream()).distinct().sorted().toList();
        return new Report(
                5,
                captureId,
                metadata.investigationId(),
                metadata.clusterId(),
                metadata.status().name(),
                metadata.startedAt(),
                metadata.completedAt(),
                new TimeRange(metadata.startedAt(), metadata.completedAt()),
                metadata.productVersion(),
                "NOT_EXPOSED_BY_KAFKA_ADMIN_API",
                new Scope("CLUSTER_METADATA", topics),
                validation.verdict().name(),
                validation.dataIntegrityVerdict().name(),
                validation.checkEvaluations(),
                evidenceReferences,
                snapshots.size(),
                timeline.entries().size(),
                first.brokerIds().size(),
                last.brokerIds().size(),
                first.partitions().size(),
                last.partitions().size(),
                signalCounts,
                "VERIFIED",
                validation,
                pollAttempts.stream().anyMatch(a -> a.status() != ObservationPollAttempt.Status.COMPLETE)
                        || !gapFindings.isEmpty() ? "DEGRADED" : "HEALTHY",
                "NOT_ASSESSED",
                false,
                false,
                false,
                false,
                pollAttempts.size(),
                java.util.Arrays.stream(ObservationPollAttempt.Status.values())
                        .collect(java.util.stream.Collectors.toMap(
                                Enum::name,
                                status -> pollAttempts.stream()
                                        .filter(attempt -> attempt.status() == status).count(),
                                (left, right) -> left,
                                java.util.LinkedHashMap::new)),
                gapFindings.stream().map(finding -> finding.type().name()
                        + " attempt=" + finding.attemptIndex()
                        + " at=" + finding.observedAt()
                        + " detail=" + finding.detail()).toList(),
                timelineItems,
                java.util.stream.Stream.concat(validation.limitations().stream(), java.util.stream.Stream.of(
                        "Snapshots are separate Admin API observations, not an atomic cluster view.",
                        "Metadata does not prove record integrity or acknowledged-write durability.",
                        "Timeline order does not prove causality.",
                        "Kafka broker version is not exposed by the Admin API evidence used by this report.",
                        "Reassignment, replica lag, and log-directory evidence describe observed metadata only; they do not prove ownership transfer, data durability, or a healthy broker.",
                        "Unsupported, unavailable, or partial operational metadata is retained explicitly and is not treated as empty or healthy."
                )).distinct().sorted().toList()
        );
    }

    private static Options parse(String[] args) {
        String bootstrap = null;
        Path config = null;
        Path database = Path.of("recoveryguard-evidence.db");
        Path report = null;
        Path metrics = null;
        Path recordEvidence = null;
        String expectedRunId = null;
        UUID evaluateInvestigationId = null;
        UUID captureIdInput = null;
        int observations = DEFAULT_OBSERVATIONS;
        int interval = DEFAULT_INTERVAL_MS;
        int timeout = DEFAULT_TIMEOUT_MS;
        int maxSampleAgeMs = 0;
        int deadlineMs = DEFAULT_DEADLINE_MS;
        boolean help = false;

        for (int index = 0; index < args.length; index++) {
            String option = args[index];
            switch (option) {
                case "--help" -> help = true;
                case "--bootstrap-server" -> bootstrap = value(args, ++index, option);
                case "--client-config" -> config = Path.of(value(args, ++index, option));
                case "--database" -> database = Path.of(value(args, ++index, option));
                case "--report" -> report = Path.of(value(args, ++index, option));
                case "--metrics" -> metrics = Path.of(value(args, ++index, option));
                case "--record-evidence" -> recordEvidence = Path.of(value(args, ++index, option));
                case "--expected-run-id" -> expectedRunId = value(args, ++index, option);
                case "--evaluate-investigation" -> evaluateInvestigationId = uuid(args, ++index, option);
                case "--capture-id" -> captureIdInput = uuid(args, ++index, option);
                case "--observations" -> observations = integer(args, ++index, option);
                case "--interval-ms" -> interval = integer(args, ++index, option);
                case "--timeout-ms" -> timeout = integer(args, ++index, option);
                case "--deadline-ms" -> deadlineMs = integer(args, ++index, option);
                case "--max-sample-age-ms" -> maxSampleAgeMs = integer(args, ++index, option);
                default -> throw new IllegalArgumentException("unknown option: " + option);
            }
        }

        if (help) {
            return new Options(bootstrap, config, database, report, metrics, recordEvidence, expectedRunId,
                    evaluateInvestigationId, captureIdInput, observations, interval, timeout, maxSampleAgeMs, deadlineMs, true);
        }
        boolean evaluateExisting = evaluateInvestigationId != null || captureIdInput != null;
        if (evaluateExisting && (evaluateInvestigationId == null || captureIdInput == null)) {
            throw new IllegalArgumentException("--evaluate-investigation and --capture-id must be used together");
        }
        if (evaluateExisting && bootstrap != null) {
            throw new IllegalArgumentException("--bootstrap-server cannot be used with stored-evidence evaluation");
        }
        if (!evaluateExisting && (bootstrap == null || bootstrap.isBlank())) {
            throw new IllegalArgumentException("--bootstrap-server is required");
        }
        if (recordEvidence != null && (expectedRunId == null || expectedRunId.isBlank())) {
            throw new IllegalArgumentException("--expected-run-id is required with --record-evidence");
        }
        if (recordEvidence == null && expectedRunId != null) {
            throw new IllegalArgumentException("--expected-run-id requires --record-evidence");
        }
        if (observations < 2 || observations > MAX_OBSERVATIONS) {
            throw new IllegalArgumentException("--observations must be between 2 and " + MAX_OBSERVATIONS);
        }
        if (interval < 0 || interval > 600_000) {
            throw new IllegalArgumentException("--interval-ms must be between 0 and 600000");
        }
        if (maxSampleAgeMs < 0 || maxSampleAgeMs > 3_600_000) {
            throw new IllegalArgumentException("--max-sample-age-ms must be between 0 and 3600000");
        }
        if (timeout < 100 || timeout > 120_000) {
            throw new IllegalArgumentException("--timeout-ms must be between 100 and 120000");
        }
        if (deadlineMs < timeout || deadlineMs > 3_600_000) {
            throw new IllegalArgumentException("--deadline-ms must be between --timeout-ms and 3600000");
        }
        return new Options(bootstrap, config, database, report, metrics, recordEvidence, expectedRunId,
                evaluateInvestigationId, captureIdInput, observations, interval, timeout, maxSampleAgeMs, deadlineMs, false);
    }

    private static UUID uuid(String[] args, int index, String option) {
        try {
            return UUID.fromString(value(args, index, option));
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException(option + " must be a UUID");
        }
    }

    private static String value(String[] args, int index, String option) {
        if (index >= args.length || args[index].isBlank() || args[index].startsWith("--")) {
            throw new IllegalArgumentException("a value is required for " + option);
        }
        return args[index];
    }

    private static int integer(String[] args, int index, String option) {
        try {
            return Integer.parseInt(value(args, index, option));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(option + " must be an integer");
        }
    }

    private static void usage(java.io.PrintStream output) {
        output.println("Usage: RecoveryCaptureMain --bootstrap-server <host:port[,host:port...]>");
        output.println("       OR --database <sqlite-file> --evaluate-investigation <uuid> --capture-id <uuid>");
        output.println("       [--client-config <properties-file>] [--database <sqlite-file>]");
        output.println("       [--observations <2..200>] [--interval-ms <0..600000>]");
        output.println("       [--timeout-ms <100..120000>] [--deadline-ms <timeout..3600000>]");
        output.println("       [--max-sample-age-ms <0..3600000>]");
        output.println("       [--report <json-file>] [--metrics <telemetry-json-file>]");
        output.println("       [--record-evidence <external-json-file> --expected-run-id <run-id>] [--help]");
        output.println("Exit codes: 0 validated; 10 failure; 20 inconclusive/not observed; 30 invalid input; 40 execution error.");
    }

    private record Options(
            String bootstrapServers,
            Path clientConfig,
            Path database,
            Path report,
            Path metrics,
            Path recordEvidence,
            String expectedRunId,
            UUID evaluateInvestigationId,
            UUID captureIdInput,
            int observations,
            int intervalMs,
            int timeoutMs,
            int maxSampleAgeMs,
            int deadlineMs,
            boolean help) {
    }

    private record Report(
            int schemaVersion,
            UUID captureId,
            UUID investigationId,
            String clusterId,
            String status,
            Instant startedAt,
            Instant completedAt,
            TimeRange timeRange,
            String productVersion,
            String kafkaVersion,
            Scope scope,
            String recoveryVerdict,
            String integrityVerdict,
            List<com.recoveryguard.engine.CheckEvaluation> checks,
            List<String> evidenceReferences,
            int observationCount,
            int timelineEntryCount,
            int initialBrokerCount,
            int finalBrokerCount,
            int initialPartitionCount,
            int finalPartitionCount,
            Map<RecoverySignal, Long> detectedSignalCounts,
            String evidenceIntegrity,
            VerdictResult validation,
            String observerHealth,
            String kafkaHealth,
            boolean recordsRead,
            boolean consumerGroupJoined,
            boolean offsetsCommitted,
            boolean kafkaStateChanged,
            int pollAttemptCount,
            Map<String, Long> pollAttemptStatusCounts,
            List<String> observationGapFindings,
            List<TimelineItem> timeline,
            List<String> limitations) {
    }

    private record Scope(String type, List<String> topics) {
    }

    private record TimeRange(Instant start, Instant end) {
    }

    private record TimelineItem(
            long sequence,
            int observationIndex,
            Instant observedAt,
            String type,
            String orderingConfidence,
            String signal,
            List<Integer> observedBrokerIds,
            List<Integer> affectedBrokerIds,
            List<String> affectedPartitions) {
    }
}
