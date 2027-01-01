package com.recoveryguard.observer;

import com.recoveryguard.benchmark.BenchmarkStatistics;
import com.recoveryguard.engine.CheckEvaluation;
import com.recoveryguard.engine.Outcome;
import com.recoveryguard.engine.VerdictResult;
import com.recoveryguard.evidence.ObservationGapFinding;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationSourceResult;
import com.recoveryguard.persistence.InvestigationMetadata;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Separate structured telemetry contract for operations. It is written only
 * when an operator supplies --metrics; the version 5 evidence report shape is
 * unchanged. Fields describe collection, gaps, storage, and verdict outcomes
 * for monitoring and do not assert Kafka health.
 */
public record CaptureTelemetry(
        int schemaVersion,
        String productVersion,
        UUID captureId,
        UUID investigationId,
        String clusterId,
        String status,
        Instant generatedAt,
        String observerHealth,
        String kafkaHealth,
        Collection collection,
        GapSummary gaps,
        Storage storage,
        Verdict verdict,
        List<String> limitations) {

    public static final int SCHEMA_VERSION = 1;

    public CaptureTelemetry {
        if (schemaVersion != SCHEMA_VERSION) {
            throw new IllegalArgumentException("Unsupported telemetry schemaVersion");
        }
        limitations = List.copyOf(limitations);
    }

    public record Collection(
            int pollAttemptCount,
            double totalCollectionDurationMs,
            double maxPollDurationMs,
            BenchmarkStatistics.Summary pollDurationMs,
            Map<String, Long> pollStatusCounts,
            Map<String, Map<String, Long>> sourceStatusCounts,
            List<String> nonCompleteSources) { }

    public record GapSummary(int count, Map<String, Long> typeCounts) { }

    public record Storage(boolean healthy, long databaseFileBytes) { }

    public record Verdict(
            String recoveryVerdict,
            String dataIntegrityVerdict,
            Map<String, Long> checkOutcomeCounts) { }

    public static CaptureTelemetry from(
            String productVersion,
            UUID captureId,
            InvestigationMetadata metadata,
            List<ObservationPollAttempt> attempts,
            List<ObservationGapFinding> gapFindings,
            VerdictResult validation,
            Path databasePath) {
        Map<String, Long> pollStatusCounts = new LinkedHashMap<>();
        for (ObservationPollAttempt.Status status : ObservationPollAttempt.Status.values()) {
            pollStatusCounts.put(status.name(), attempts.stream()
                    .filter(attempt -> attempt.status() == status).count());
        }
        Map<String, Map<String, Long>> sourceCounts = new java.util.TreeMap<>();
        List<Double> pollDurations = new ArrayList<>();
        long totalDurationNanos = 0;
        long maxDurationNanos = 0;
        boolean anyIncomplete = false;
        for (ObservationPollAttempt attempt : attempts) {
            long duration = Duration.between(attempt.startedAt(), attempt.completedAt()).toNanos();
            totalDurationNanos += Math.max(0, duration);
            maxDurationNanos = Math.max(maxDurationNanos, Math.max(0, duration));
            pollDurations.add(Math.max(0, duration) / 1_000_000.0);
            if (attempt.status() != ObservationPollAttempt.Status.COMPLETE) anyIncomplete = true;
            for (ObservationSourceResult source : attempt.sources()) {
                sourceCounts.computeIfAbsent(source.source(), key -> new LinkedHashMap<>());
                Map<String, Long> statuses = sourceCounts.get(source.source());
                statuses.merge(source.status().name(), 1L, Long::sum);
                if (source.status() != ObservationSourceResult.Status.COMPLETE) {
                    anyIncomplete = true;
                }
            }
        }
        List<String> nonCompleteSources = sourceCounts.entrySet().stream()
                .filter(entry -> entry.getValue().entrySet().stream()
                        .anyMatch(status -> !status.getKey().equals(
                                ObservationSourceResult.Status.COMPLETE.name())
                                && status.getValue() > 0))
                .map(Map.Entry::getKey).toList();
        Map<String, Long> gapTypes = new LinkedHashMap<>();
        for (ObservationGapFinding.Type type : ObservationGapFinding.Type.values()) {
            long count = gapFindings.stream().filter(finding -> finding.type() == type).count();
            if (count > 0) gapTypes.put(type.name(), count);
        }
        Map<String, Long> outcomeCounts = new LinkedHashMap<>();
        for (Outcome outcome : Outcome.values()) {
            outcomeCounts.put(outcome.name(), validation.checkEvaluations().stream()
                    .map(CheckEvaluation::outcome)
                    .filter(value -> value == outcome)
                    .count());
        }
        String observerHealth = anyIncomplete || !gapFindings.isEmpty() ? "DEGRADED" : "HEALTHY";
        long databaseBytes = databaseFileBytes(databasePath);
        return new CaptureTelemetry(
                SCHEMA_VERSION,
                productVersion,
                captureId,
                metadata.investigationId(),
                metadata.clusterId(),
                metadata.status().name(),
                Instant.now(),
                observerHealth,
                "NOT_ASSESSED",
                new Collection(
                        attempts.size(),
                        totalDurationNanos / 1_000_000.0,
                        maxDurationNanos / 1_000_000.0,
                        BenchmarkStatistics.summarize(pollDurations),
                        pollStatusCounts,
                        sourceCounts,
                        nonCompleteSources),
                new GapSummary(gapFindings.size(), gapTypes),
                new Storage(true, databaseBytes),
                new Verdict(validation.verdict().name(), validation.dataIntegrityVerdict().name(),
                        outcomeCounts),
                List.of(
                        "Telemetry describes this local CLI capture only; it is not a service readiness or liveness endpoint.",
                        "observerHealth reports this capture's completeness; kafkaHealth is not assessed by Observer metadata alone.",
                        "Kafka transport, broker, and client library logs are outside this JSON document."));
    }

    private static long databaseFileBytes(Path databasePath) {
        if (databasePath == null) return 0;
        long total = 0;
        for (String suffix : List.of("", "-wal", "-shm")) {
            try {
                Path path = Path.of(databasePath.toAbsolutePath().normalize() + suffix);
                if (Files.exists(path)) total += Files.size(path);
            } catch (IOException ignored) {
                // Telemetry is best-effort for file size; missing file becomes zero.
            }
        }
        return total;
    }
}
