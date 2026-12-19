package com.recoveryguard.engine;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineEntry;
import com.recoveryguard.evidence.RecoverySignal;
import com.recoveryguard.evidence.TimelineEntryType;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Objects;

/**
 * Evaluates the persisted Kafka metadata evidence for one investigation.
 *
 * <p>The first snapshot defines the in-scope partitions. A missing leader is
 * inconclusive because this capture has no approved recovery deadline.
 * A leader outside ISR proves a metadata recovery invariant violation. It
 * does not prove record loss.</p>
 *
 * <p>This evaluator has no Kafka, filesystem, database, clock, or network
 * dependency. The caller supplies snapshots and the reconstructed timeline.</p>
 */
public final class RecoveryEvidenceEvaluator {

    private static final String HASH_LIMITATION =
            "Stored hash verification does not prove source authenticity or record integrity.";
    private static final String SNAPSHOT_LIMITATION =
            "Metadata snapshots are separate Admin API observations, not an atomic cluster view.";
    private static final String LEADER_LIMITATION =
            "A missing leader in the final observation is inconclusive without an approved recovery deadline.";
    private static final String ISR_LIMITATION =
            "A leader outside ISR proves a metadata recovery invariant violation; it does not prove record loss.";

    private static final Comparator<PartitionRef> PARTITION_ORDER =
            Comparator.comparing(PartitionRef::topic)
                    .thenComparingInt(PartitionRef::partition);

    public List<CheckResult> evaluate(
            String investigationId,
            String expectedClusterId,
            boolean captureCompleted,
            boolean evidenceIntegrityVerified,
            int expectedObservationCount,
            List<ClusterMetadataSnapshot> inputSnapshots,
            RecoveryTimeline timeline) {
        return evaluate(
                investigationId,
                expectedClusterId,
                captureCompleted,
                evidenceIntegrityVerified,
                expectedObservationCount,
                inputSnapshots,
                timeline,
                null);
    }

    public List<CheckResult> evaluate(
            String investigationId,
            String expectedClusterId,
            boolean captureCompleted,
            boolean evidenceIntegrityVerified,
            int expectedObservationCount,
            List<ClusterMetadataSnapshot> inputSnapshots,
            RecoveryTimeline timeline,
            LoadedRecordIntegrityEvidence recordEvidence) {

        requireText(investigationId, "investigationId");
        requireText(expectedClusterId, "expectedClusterId");
        if (expectedObservationCount < 2) {
            throw new IllegalArgumentException("expectedObservationCount must be at least 2");
        }
        Objects.requireNonNull(inputSnapshots, "snapshots must not be null");
        Objects.requireNonNull(timeline, "timeline must not be null");

        List<ClusterMetadataSnapshot> snapshots = List.copyOf(inputSnapshots);

        String investigationRef = "investigation:" + investigationId;
        List<String> snapshotRefs = snapshotRefs(investigationId, snapshots.size());

        boolean evidenceUsable = captureCompleted && evidenceIntegrityVerified;
        Outcome captureOutcome = evidenceUsable ? Outcome.PASS : Outcome.INCONCLUSIVE;
        List<String> captureLimitations = new ArrayList<>();
        captureLimitations.add(HASH_LIMITATION);
        if (!captureCompleted) {
            captureLimitations.add("The investigation did not complete.");
        }
        if (!evidenceIntegrityVerified) {
            captureLimitations.add("Stored evidence hash verification did not pass.");
        }

        CheckResult captureCheck = new CheckResult(
                "EVIDENCE_CAPTURE_COMPLETED",
                Kind.EVIDENCE_GATE,
                true,
                captureOutcome,
                List.of(investigationRef),
                captureLimitations);

        boolean identityStable = evidenceUsable
                && !snapshots.isEmpty()
                && expectedClusterId.equals(timeline.clusterId())
                && snapshots.stream().allMatch(
                        snapshot -> expectedClusterId.equals(snapshot.clusterId()));

        CheckResult identityCheck = new CheckResult(
                "EVIDENCE_CLUSTER_IDENTITY_STABLE",
                Kind.EVIDENCE_GATE,
                true,
                identityStable ? Outcome.PASS : Outcome.INCONCLUSIVE,
                identityEvidenceRefs(investigationRef, snapshotRefs, timeline),
                List.of("Cluster identity continuity does not prove broker data integrity."));

        boolean observationCoverageComplete = identityStable
                && hasCompleteObservationCoverage(expectedObservationCount, snapshots, timeline);

        CheckResult coverageCheck = new CheckResult(
                "EVIDENCE_OBSERVATION_COVERAGE",
                Kind.EVIDENCE_GATE,
                true,
                observationCoverageComplete ? Outcome.PASS : Outcome.INCONCLUSIVE,
                coverageEvidenceRefs(investigationRef, snapshotRefs, timeline),
                List.of(SNAPSHOT_LIMITATION));

        CheckResult unclassifiedChangeCheck = evaluateUnclassifiedChanges(
                investigationId, snapshots, timeline);
        boolean metadataEvidenceUsable = captureOutcome == Outcome.PASS
                && identityStable
                && observationCoverageComplete;
        boolean positiveMetadataEvidenceUsable = metadataEvidenceUsable
                && unclassifiedChangeCheck.outcome() == Outcome.PASS;

        List<PartitionRef> inScopePartitions = snapshots.isEmpty()
                ? List.of()
                : snapshots.get(0).partitions().keySet().stream()
                        .sorted(PARTITION_ORDER)
                        .toList();

        CheckResult leaderPresentCheck = evaluateFinalLeaderPresence(
                investigationId, snapshots, inScopePartitions, positiveMetadataEvidenceUsable);
        CheckResult leaderInIsrCheck = evaluateFinalLeaderInIsr(
                investigationId, snapshots, inScopePartitions, metadataEvidenceUsable);
        CheckResult transitionObservedCheck = evaluateRecoveryTransitionObserved(
                snapshots, timeline, snapshotRefs, positiveMetadataEvidenceUsable);

        List<CheckResult> results = new ArrayList<>(List.of(
                captureCheck,
                identityCheck,
                coverageCheck,
                unclassifiedChangeCheck,
                transitionObservedCheck,
                leaderPresentCheck,
                leaderInIsrCheck));

        if (unclassifiedChangeCheck.outcome() != Outcome.PASS) {
            List<CheckResult> guarded = new ArrayList<>();
            for (CheckResult check : results) {
                if (check.kind() == Kind.RECOVERY_PROOF
                        && check.outcome() != Outcome.VIOLATION_PROVEN) {
                    List<String> limitations = new ArrayList<>(check.limitations());
                    limitations.add("Unclassified metadata changes prevent a positive recovery claim.");
                    guarded.add(new CheckResult(check.checkId(), check.kind(), check.required(),
                            Outcome.INCONCLUSIVE, check.evidenceRefs(), limitations));
                } else {
                    guarded.add(check);
                }
            }
            results = guarded;
        }
        if (recordEvidence != null) {
            results.add(new RecordIntegrityEvidenceEvaluator()
                    .evaluate(expectedClusterId, recordEvidence));
        }
        return List.copyOf(results);
    }

    /** Evaluates metadata evidence with a poll ledger. Gaps block positive claims, not proven violations. */
    public List<CheckResult> evaluateWithObservationAttempts(
            String investigationId, String expectedClusterId, boolean captureCompleted,
            boolean evidenceIntegrityVerified, int expectedObservationCount,
            List<ClusterMetadataSnapshot> snapshots, RecoveryTimeline timeline,
            LoadedRecordIntegrityEvidence recordEvidence,
            List<com.recoveryguard.evidence.ObservationPollAttempt> attempts,
            com.recoveryguard.evidence.ObservationGapPolicy policy, java.time.Instant evaluatedAt) {
        List<CheckResult> base = evaluate(investigationId, expectedClusterId, captureCompleted,
                evidenceIntegrityVerified, expectedObservationCount, snapshots, timeline, recordEvidence);
        List<com.recoveryguard.evidence.ObservationGapFinding> findings =
                com.recoveryguard.evidence.ObservationGapAnalyzer.analyze(attempts, policy, evaluatedAt);
        List<String> refs = findings.stream().flatMap(f -> f.evidenceRefs().stream())
                .distinct().sorted().toList();
        List<CheckResult> adjusted = new ArrayList<>();
        for (CheckResult check : base) {
            boolean dependent = check.kind() == Kind.RECOVERY_PROOF
                    || check.checkId().equals("EVIDENCE_OBSERVATION_COVERAGE")
                    || check.checkId().equals("UNCLASSIFIED_METADATA_CHANGE");
            if (dependent && !findings.isEmpty() && check.outcome() != Outcome.VIOLATION_PROVEN
                    && check.outcome() != Outcome.ERROR && check.outcome() != Outcome.WARN) {
                List<String> evidence = new ArrayList<>(check.evidenceRefs());
                evidence.addAll(refs);
                List<String> limits = new ArrayList<>(check.limitations());
                limits.add("Observation gaps make this check inconclusive: "
                        + findings.stream().map(f -> f.type().name()).distinct().sorted().toList());
                adjusted.add(new CheckResult(check.checkId(), check.kind(), check.required(),
                        Outcome.INCONCLUSIVE, evidence.stream().distinct().sorted().toList(), limits));
            } else adjusted.add(check);
        }
        adjusted.add(new CheckResult("EVIDENCE_OBSERVATION_GAPS", Kind.EVIDENCE_GATE, true,
                findings.isEmpty() ? Outcome.PASS : Outcome.INCONCLUSIVE, refs,
                findings.isEmpty()
                        ? List.of("No gap was detected within the configured poll schedule and sample-age limits.")
                        : findings.stream().map(f -> f.type().name() + ": " + f.detail())
                                .distinct().sorted().toList()));
        return List.copyOf(adjusted);
    }

    private static CheckResult evaluateUnclassifiedChanges(
            String investigationId,
            List<ClusterMetadataSnapshot> snapshots,
            RecoveryTimeline timeline) {
        List<String> refs = new ArrayList<>(snapshotRefs(investigationId, snapshots.size()));
        List<String> unclassifiedEntries = timeline.entries().stream()
                .filter(entry -> entry.event() != null
                        && entry.event().signal() == RecoverySignal.UNCLASSIFIED_CHANGE)
                .map(entry -> "timeline-entry:" + entry.sequence())
                .sorted()
                .toList();
        refs.addAll(unclassifiedEntries);
        if (unclassifiedEntries.isEmpty()) {
            return new CheckResult(
                    "UNCLASSIFIED_METADATA_CHANGE",
                    Kind.EVIDENCE_GATE,
                    true,
                    Outcome.PASS,
                    refs,
                    List.of("No unclassified metadata difference was found between the supplied snapshots."));
        }
        return new CheckResult(
                "UNCLASSIFIED_METADATA_CHANGE",
                Kind.EVIDENCE_GATE,
                true,
                Outcome.INCONCLUSIVE,
                refs,
                List.of("A metadata difference has no classified transition detector. Both source snapshots are retained; no transition or cause is inferred."));
    }

    private static CheckResult evaluateRecoveryTransitionObserved(
            List<ClusterMetadataSnapshot> snapshots,
            RecoveryTimeline timeline,
            List<String> snapshotRefs,
            boolean metadataEvidenceUsable) {
        List<String> refs = new ArrayList<>(snapshotRefs);
        refs.add("timeline:cluster:" + timeline.clusterId());
        timeline.entries().stream()
                .filter(entry -> entry.type() != TimelineEntryType.SNAPSHOT)
                .map(entry -> "timeline-entry:" + entry.sequence())
                .forEach(refs::add);

        if (!metadataEvidenceUsable) {
            return new CheckResult(
                    "RECOVERY_TRANSITION_OBSERVED",
                    Kind.RECOVERY_PROOF,
                    true,
                    Outcome.INCONCLUSIVE,
                    refs,
                    List.of("The capture is incomplete or its evidence gates did not pass."));
        }

        if (hasObservedRecoveryTransition(snapshots, timeline)) {
            return new CheckResult(
                    "RECOVERY_TRANSITION_OBSERVED",
                    Kind.RECOVERY_PROOF,
                    true,
                    Outcome.PASS,
                    refs,
                    List.of("A metadata transition was observed. Its cause is not established by metadata alone."));
        }

        return new CheckResult(
                "RECOVERY_TRANSITION_OBSERVED",
                Kind.RECOVERY_PROOF,
                true,
                Outcome.NOT_OBSERVED,
                refs,
                List.of("No broker return, leader transition, or replica return to ISR was observed. A failure that starts and ends between polls may be missed."));
    }

    private static boolean hasObservedRecoveryTransition(
            List<ClusterMetadataSnapshot> snapshots,
            RecoveryTimeline timeline) {
        Map<Integer, Long> brokerUnavailableAt = new HashMap<>();
        for (RecoveryTimelineEntry entry : timeline.entries()) {
            if (entry.event() == null) {
                continue;
            }
            RecoverySignal signal = entry.event().signal();
            if (signal == RecoverySignal.BROKER_UNAVAILABLE) {
                for (Integer brokerId : entry.event().affectedBrokerIds()) {
                    brokerUnavailableAt.putIfAbsent(brokerId, entry.sequence());
                }
            } else if (signal == RecoverySignal.BROKER_AVAILABLE) {
                for (Integer brokerId : entry.event().affectedBrokerIds()) {
                    Long unavailableSequence = brokerUnavailableAt.get(brokerId);
                    if (unavailableSequence != null && unavailableSequence < entry.sequence()) {
                        return true;
                    }
                }
            } else if (signal == RecoverySignal.LEADER_CHANGED) {
                // A leader change is an observed partition transition. The final
                // leader-in-ISR check separately validates the final metadata state.
                return true;
            }
        }

        Map<PartitionRef, Set<Integer>> removedFromIsr = new HashMap<>();
        for (int index = 1; index < snapshots.size(); index++) {
            ClusterMetadataSnapshot before = snapshots.get(index - 1);
            ClusterMetadataSnapshot after = snapshots.get(index);
            for (PartitionRef partition : before.partitions().keySet()) {
                PartitionMetadataSnapshot current = after.partitions().get(partition);
                if (current == null) {
                    continue;
                }
                PartitionMetadataSnapshot previous = before.partitions().get(partition);
                Set<Integer> removed = new java.util.HashSet<>(previous.isrIds());
                removed.removeAll(current.isrIds());
                removedFromIsr.computeIfAbsent(partition, ignored -> new java.util.HashSet<>())
                        .addAll(removed);

                Set<Integer> added = new java.util.HashSet<>(current.isrIds());
                added.removeAll(previous.isrIds());
                Set<Integer> previouslyRemoved = removedFromIsr.getOrDefault(partition, Set.of());
                if (added.stream().anyMatch(previouslyRemoved::contains)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static CheckResult evaluateFinalLeaderPresence(
            String investigationId,
            List<ClusterMetadataSnapshot> snapshots,
            List<PartitionRef> inScopePartitions,
            boolean metadataEvidenceUsable) {

        List<String> refs = finalPartitionRefs(investigationId, snapshots, inScopePartitions);
        if (!metadataEvidenceUsable || snapshots.isEmpty() || inScopePartitions.isEmpty()) {
            return new CheckResult(
                    "METADATA_FINAL_LEADER_PRESENT",
                    Kind.RECOVERY_PROOF,
                    true,
                    Outcome.INCONCLUSIVE,
                    refs,
                    List.of(LEADER_LIMITATION, "Required evidence gates did not pass or no in-scope partitions were observed."));
        }

        ClusterMetadataSnapshot finalSnapshot = snapshots.get(snapshots.size() - 1);
        boolean everyPartitionHasLeader = inScopePartitions.stream().allMatch(partition -> {
            PartitionMetadataSnapshot metadata = finalSnapshot.partitions().get(partition);
            return metadata != null && metadata.leaderId() != null;
        });

        return new CheckResult(
                "METADATA_FINAL_LEADER_PRESENT",
                Kind.RECOVERY_PROOF,
                true,
                everyPartitionHasLeader ? Outcome.PASS : Outcome.INCONCLUSIVE,
                refs,
                everyPartitionHasLeader
                        ? List.of(SNAPSHOT_LIMITATION)
                        : List.of(LEADER_LIMITATION));
    }

    private static CheckResult evaluateFinalLeaderInIsr(
            String investigationId,
            List<ClusterMetadataSnapshot> snapshots,
            List<PartitionRef> inScopePartitions,
            boolean metadataEvidenceUsable) {

        if (!metadataEvidenceUsable || snapshots.isEmpty() || inScopePartitions.isEmpty()) {
            return new CheckResult(
                    "METADATA_FINAL_LEADER_IN_ISR",
                    Kind.RECOVERY_PROOF,
                    true,
                    Outcome.INCONCLUSIVE,
                    finalPartitionRefs(investigationId, snapshots, inScopePartitions),
                    List.of(ISR_LIMITATION, "Required evidence gates did not pass or no in-scope partitions were observed."));
        }

        ClusterMetadataSnapshot finalSnapshot = snapshots.get(snapshots.size() - 1);
        List<PartitionRef> nonIsrLeaders = new ArrayList<>();
        boolean hasUnresolvedPartition = false;

        for (PartitionRef partition : inScopePartitions) {
            PartitionMetadataSnapshot metadata = finalSnapshot.partitions().get(partition);
            if (metadata == null || metadata.leaderId() == null) {
                hasUnresolvedPartition = true;
            } else if (!metadata.isrIds().contains(metadata.leaderId())) {
                nonIsrLeaders.add(partition);
            }
        }

        if (!nonIsrLeaders.isEmpty()) {
            return new CheckResult(
                    "METADATA_FINAL_LEADER_IN_ISR",
                    Kind.RECOVERY_PROOF,
                    true,
                    Outcome.VIOLATION_PROVEN,
                    finalPartitionRefs(investigationId, snapshots, nonIsrLeaders),
                    List.of(ISR_LIMITATION));
        }

        return new CheckResult(
                "METADATA_FINAL_LEADER_IN_ISR",
                Kind.RECOVERY_PROOF,
                true,
                hasUnresolvedPartition ? Outcome.INCONCLUSIVE : Outcome.PASS,
                finalPartitionRefs(investigationId, snapshots, inScopePartitions),
                hasUnresolvedPartition
                        ? List.of(ISR_LIMITATION, "One or more in-scope partitions have no final leader observation.")
                        : List.of(ISR_LIMITATION));
    }

    private static boolean hasCompleteObservationCoverage(
            int expectedObservationCount,
            List<ClusterMetadataSnapshot> snapshots,
            RecoveryTimeline timeline) {

        if (snapshots.size() != expectedObservationCount) {
            return false;
        }

        Map<Integer, List<RecoveryTimelineEntry>> snapshotEntries = new HashMap<>();
        for (RecoveryTimelineEntry entry : timeline.entries()) {
            if (entry.type() == TimelineEntryType.SNAPSHOT) {
                snapshotEntries.computeIfAbsent(entry.observationIndex(), ignored -> new ArrayList<>())
                        .add(entry);
            }
        }

        if (snapshotEntries.size() != expectedObservationCount) {
            return false;
        }

        for (int index = 0; index < expectedObservationCount; index++) {
            List<RecoveryTimelineEntry> entries = snapshotEntries.get(index);
            if (entries == null || entries.size() != 1) {
                return false;
            }
            RecoveryTimelineEntry entry = entries.get(0);
            if (!snapshots.get(index).equals(entry.snapshot())
                    || !snapshots.get(index).observedAt().equals(entry.observedAt())) {
                return false;
            }
        }
        return true;
    }

    private static List<String> snapshotRefs(
            String investigationId,
            int snapshotCount) {
        List<String> refs = new ArrayList<>();
        for (int index = 0; index < snapshotCount; index++) {
            refs.add(observationRef(investigationId, index));
        }
        return List.copyOf(refs);
    }

    private static List<String> identityEvidenceRefs(
            String investigationRef,
            List<String> snapshotRefs,
            RecoveryTimeline timeline) {
        List<String> refs = new ArrayList<>(snapshotRefs);
        refs.add(investigationRef);
        refs.add("timeline:cluster:" + timeline.clusterId());
        return refs.stream().distinct().sorted().toList();
    }

    private static List<String> coverageEvidenceRefs(
            String investigationRef,
            List<String> snapshotRefs,
            RecoveryTimeline timeline) {
        List<String> refs = new ArrayList<>(snapshotRefs);
        refs.add(investigationRef);
        timeline.entries().stream()
                .filter(entry -> entry.type() == TimelineEntryType.SNAPSHOT)
                .map(entry -> "timeline-entry:" + entry.sequence())
                .forEach(refs::add);
        return refs.stream().distinct().sorted().toList();
    }

    private static List<String> finalPartitionRefs(
            String investigationId,
            List<ClusterMetadataSnapshot> snapshots,
            List<PartitionRef> partitions) {
        if (snapshots.isEmpty()) {
            return List.of("investigation:" + investigationId);
        }
        int finalObservationIndex = snapshots.size() - 1;
        return partitions.stream()
                .sorted(PARTITION_ORDER)
                .map(partition -> observationRef(investigationId, finalObservationIndex)
                        + "/partition:" + partition.topic() + ":" + partition.partition())
                .toList();
    }

    private static String observationRef(String investigationId, int index) {
        return "investigation:" + investigationId + "/observation:" + index;
    }

    private static void requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }
}
