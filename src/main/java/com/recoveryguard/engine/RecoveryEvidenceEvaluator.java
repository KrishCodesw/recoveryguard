package com.recoveryguard.engine;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineEntry;
import com.recoveryguard.evidence.TimelineEntryType;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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

        boolean metadataEvidenceUsable = captureOutcome == Outcome.PASS
                && identityStable
                && observationCoverageComplete;

        List<PartitionRef> inScopePartitions = snapshots.isEmpty()
                ? List.of()
                : snapshots.get(0).partitions().keySet().stream()
                        .sorted(PARTITION_ORDER)
                        .toList();

        CheckResult leaderPresentCheck = evaluateFinalLeaderPresence(
                investigationId, snapshots, inScopePartitions, metadataEvidenceUsable);
        CheckResult leaderInIsrCheck = evaluateFinalLeaderInIsr(
                investigationId, snapshots, inScopePartitions, metadataEvidenceUsable);

        List<CheckResult> results = new ArrayList<>(List.of(
                captureCheck,
                identityCheck,
                coverageCheck,
                leaderPresentCheck,
                leaderInIsrCheck));

        if (recordEvidence != null) {
            results.add(new RecordIntegrityEvidenceEvaluator()
                    .evaluate(expectedClusterId, recordEvidence));
        }
        return List.copyOf(results);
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
