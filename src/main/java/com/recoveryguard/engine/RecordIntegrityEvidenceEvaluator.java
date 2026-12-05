package com.recoveryguard.engine;

import com.recoveryguard.engine.RecordIntegrityEvidence.ObservedRecord;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerOutcome;
import com.recoveryguard.engine.RecordIntegrityEvidence.ProducerRecordOutcome;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Evaluates an independent producer ledger against a complete post-recovery
 * record inventory. This class performs no Kafka or file I/O.
 */
public final class RecordIntegrityEvidenceEvaluator {

    private static final String PROVENANCE_LIMITATION =
            "RecoveryGuard hashes the supplied evidence file but does not authenticate its producer or readback source.";
    private static final String COVERAGE_LIMITATION =
            "A positive result requires complete producer outcomes and a complete post-recovery readback.";
    private static final String LOCATION_LIMITATION =
            "The acknowledged topic, partition, and offset are compared with the independent readback.";
    private static final String UNKNOWN_LIMITATION =
            "Unknown producer outcomes and observed records with non-acknowledged outcomes cannot prove acknowledged-write loss or preservation.";

    public CheckResult evaluate(
            String expectedClusterId,
            LoadedRecordIntegrityEvidence loadedEvidence) {

        if (expectedClusterId == null || expectedClusterId.isBlank()) {
            throw new IllegalArgumentException("expectedClusterId must not be blank");
        }
        if (loadedEvidence == null) {
            throw new IllegalArgumentException("loadedEvidence must not be null");
        }

        RecordIntegrityEvidence evidence = loadedEvidence.evidence();
        RecordIntegrityEvidence.ProducerAcknowledgementSource producer =
                evidence.producerAcknowledgements();
        RecordIntegrityEvidence.PostRecoveryReadbackSource readback =
                evidence.postRecoveryReadback();

        String bundleRef = "record-evidence:sha256:" + loadedEvidence.documentSha256();
        List<String> sourceRefs = List.of(
                "run:" + evidence.runId(),
                "producer-source:" + producer.sourceId(),
                "readback-source:" + readback.sourceId(),
                bundleRef);

        List<String> limitations = new ArrayList<>();
        limitations.add(PROVENANCE_LIMITATION);
        limitations.add(LOCATION_LIMITATION);

        if (!expectedClusterId.equals(evidence.clusterId())) {
            return result(Outcome.INCONCLUSIVE, sourceRefs,
                    append(limitations, "Record evidence belongs to a different Kafka cluster."));
        }
        if (producer.sourceId().equals(readback.sourceId())) {
            return result(Outcome.INCONCLUSIVE, sourceRefs,
                    append(limitations, "Producer and readback evidence must have distinct source identities."));
        }
        if (!producer.complete() || !readback.complete()) {
            return result(Outcome.INCONCLUSIVE, sourceRefs,
                    append(limitations, COVERAGE_LIMITATION));
        }

        Map<String, ProducerRecordOutcome> producerById = new HashMap<>();
        Set<String> duplicateProducerIds = new TreeSet<>();
        Set<String> topicNames = new HashSet<>();

        for (ProducerRecordOutcome outcome : producer.outcomes()) {
            if (outcome.outcome() == ProducerOutcome.ACKNOWLEDGED) {
                topicNames.add(outcome.topic());
            }
            if (producerById.putIfAbsent(outcome.recordId(), outcome) != null) {
                duplicateProducerIds.add(outcome.recordId());
            }
        }

        if (!duplicateProducerIds.isEmpty()) {
            return result(Outcome.INCONCLUSIVE,
                    recordRefs(sourceRefs, duplicateProducerIds),
                    append(limitations, "Producer evidence contains duplicate record outcomes."));
        }

        if (topicNames.size() > 1) {
            return result(Outcome.INCONCLUSIVE, sourceRefs,
                    append(limitations, "Producer evidence contains more than one topic."));
        }
        if (topicNames.size() == 1) {
            String expectedTopic = topicNames.iterator().next();
            boolean foreignTopic = readback.records().stream()
                    .anyMatch(record -> !expectedTopic.equals(record.topic()));
            if (foreignTopic) {
                return result(Outcome.INCONCLUSIVE, sourceRefs,
                        append(limitations, "Readback evidence contains records outside the acknowledged topic."));
            }
        }

        Map<String, List<ObservedRecord>> observedById = new HashMap<>();
        for (ObservedRecord record : readback.records()) {
            observedById.computeIfAbsent(record.recordId(), ignored -> new ArrayList<>())
                    .add(record);
        }

        Set<String> duplicateObservedIds = new TreeSet<>();
        for (Map.Entry<String, List<ObservedRecord>> entry : observedById.entrySet()) {
            if (entry.getValue().size() > 1) {
                duplicateObservedIds.add(entry.getKey());
            }
        }
        if (!duplicateObservedIds.isEmpty()) {
            return result(Outcome.VIOLATION_PROVEN,
                    recordRefs(sourceRefs, duplicateObservedIds),
                    append(limitations, "The complete readback contains duplicate record IDs."));
        }

        Set<String> untrackedIds = new TreeSet<>();
        for (String recordId : observedById.keySet()) {
            if (!producerById.containsKey(recordId)) {
                untrackedIds.add(recordId);
            }
        }

        Set<String> violatingIds = new TreeSet<>();
        Set<String> unresolvedIds = new TreeSet<>();
        int acknowledgedCount = 0;

        for (ProducerRecordOutcome expected : producer.outcomes()) {
            if (expected.outcome() != ProducerOutcome.ACKNOWLEDGED) {
                if (expected.outcome() == ProducerOutcome.UNKNOWN) {
                    unresolvedIds.add(expected.recordId());
                } else if (expected.outcome() == ProducerOutcome.NOT_ACKNOWLEDGED
                        && observedById.containsKey(expected.recordId())) {
                    // The Lab uses NOT_ACKNOWLEDGED only for a definitive send rejection.
                    // A matching record in a complete readback contradicts that result.
                    violatingIds.add(expected.recordId());
                }
                continue;
            }

            acknowledgedCount++;
            List<ObservedRecord> actualRecords =
                    observedById.getOrDefault(expected.recordId(), List.of());

            if (actualRecords.isEmpty()) {
                violatingIds.add(expected.recordId());
                continue;
            }

            ObservedRecord actual = actualRecords.get(0);
            boolean payloadMatches = expected.payloadSha256().equals(actual.payloadSha256());
            boolean locationMatches = expected.topic().equals(actual.topic())
                    && expected.partition().equals(actual.partition())
                    && expected.offset().equals(actual.offset());

            if (!payloadMatches || !locationMatches) {
                violatingIds.add(expected.recordId());
            }
        }

        if (!violatingIds.isEmpty()) {
            return result(Outcome.VIOLATION_PROVEN,
                    recordRefs(sourceRefs, union(violatingIds, untrackedIds)),
                    append(limitations,
                            "One or more producer-acknowledged records are missing or do not match their acknowledged payload and location."));
        }

        if (acknowledgedCount == 0) {
            List<String> noAcknowledgementLimitations =
                    append(limitations, "The producer evidence contains no confirmed acknowledgements.");
            Set<String> unresolved = new TreeSet<>(unresolvedIds);
            unresolved.addAll(untrackedIds);
            if (!unresolved.isEmpty()) {
                noAcknowledgementLimitations =
                        append(noAcknowledgementLimitations, UNKNOWN_LIMITATION);
            }
            return result(Outcome.INCONCLUSIVE,
                    recordRefs(sourceRefs, unresolved),
                    noAcknowledgementLimitations);
        }

        if (!unresolvedIds.isEmpty() || !untrackedIds.isEmpty()) {
            Set<String> unresolved = new TreeSet<>(unresolvedIds);
            unresolved.addAll(untrackedIds);
            return result(Outcome.INCONCLUSIVE,
                    recordRefs(sourceRefs, unresolved),
                    append(limitations, UNKNOWN_LIMITATION));
        }

        return result(Outcome.PASS,
                recordRefs(sourceRefs, Set.of()),
                limitations);
    }

    private static CheckResult result(
            Outcome outcome,
            List<String> refs,
            List<String> limitations) {
        return new CheckResult(
                "RECORD_ACKNOWLEDGEMENTS_PRESERVED",
                Kind.INTEGRITY_PROOF,
                true,
                outcome,
                refs,
                limitations);
    }

    private static List<String> recordRefs(
            List<String> sourceRefs,
            Set<String> recordIds) {
        TreeSet<String> refs = new TreeSet<>(sourceRefs);
        recordIds.forEach(id -> refs.add("record:" + id));
        return List.copyOf(refs);
    }

    private static Set<String> union(Set<String> left, Set<String> right) {
        Set<String> combined = new TreeSet<>(left);
        combined.addAll(right);
        return combined;
    }

    private static List<String> append(List<String> values, String additional) {
        List<String> result = new ArrayList<>(values);
        result.add(additional);
        return List.copyOf(result);
    }
}
