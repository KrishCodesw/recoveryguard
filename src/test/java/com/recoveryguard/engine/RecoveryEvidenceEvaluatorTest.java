package com.recoveryguard.engine;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ObservationGapPolicy;
import com.recoveryguard.evidence.ObservationPollAttempt;
import com.recoveryguard.evidence.ObservationSourceResult;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineEntry;
import com.recoveryguard.evidence.RecoveryTimelineReconstructor;
import com.recoveryguard.evidence.TimelineEntryType;
import com.recoveryguard.evidence.TimelineOrderingConfidence;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RecoveryEvidenceEvaluatorTest {

    private static final String INVESTIGATION_ID = "test-investigation";
    private static final String CLUSTER_ID = "cluster-1";
    private static final PartitionRef PARTITION = new PartitionRef("orders", 0);
    private static final Instant FIRST_AT = Instant.parse("2026-12-01T10:00:00Z");
    private static final Instant FINAL_AT = Instant.parse("2026-12-01T10:00:01Z");

    @Test
    void healthyFinalMetadataWithoutAnObservedTransitionIsNotReportedAsRecovered() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(1, Set.of(1, 2, 3), Set.of(1, 2, 3)));
        VerdictResult result = decide(snapshots, timeline(CLUSTER_ID, snapshots), true, 2, CLUSTER_ID);

        assertEquals(Verdict.RECOVERY_NOT_OBSERVED, result.verdict());
        assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
        assertEquals(Outcome.NOT_OBSERVED, check(result, "RECOVERY_TRANSITION_OBSERVED").outcome());
        assertEquals(Outcome.PASS, check(result, "METADATA_FINAL_LEADER_PRESENT").outcome());
        assertEquals(Outcome.PASS, check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
    }

    @Test
    void observedBrokerOutageAndReturnCanValidateRecovery() {
        List<ClusterMetadataSnapshot> snapshots = List.of(
                new ClusterMetadataSnapshot(CLUSTER_ID, FIRST_AT,
                        Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 2, 3), Set.of(1, 2, 3)))),
                new ClusterMetadataSnapshot(CLUSTER_ID, FIRST_AT.plusSeconds(1),
                        Set.of(1, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 2, 3), Set.of(1, 3)))),
                new ClusterMetadataSnapshot(CLUSTER_ID, FIRST_AT.plusSeconds(2),
                        Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 2, 3), Set.of(1, 2, 3)))));
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor().reconstruct(snapshots);
        VerdictResult result = decide(snapshots, timeline, true, 3, CLUSTER_ID);

        assertEquals(Verdict.RECOVERY_VALIDATED, result.verdict());
        assertEquals(Outcome.PASS, check(result, "RECOVERY_TRANSITION_OBSERVED").outcome());
        assertEquals(List.of(), result.notObservedCheckIds());
    }

    @Test
    void ordinaryLeaderChangeDoesNotProveRecovery() {
        List<ClusterMetadataSnapshot> snapshots = List.of(
                new ClusterMetadataSnapshot(CLUSTER_ID, FIRST_AT, Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 2, 3), Set.of(1, 2, 3)))),
                new ClusterMetadataSnapshot(CLUSTER_ID, FINAL_AT, Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                2, Set.of(1, 2, 3), Set.of(1, 2, 3)))));
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor().reconstruct(snapshots);

        VerdictResult result = decide(snapshots, timeline, true, 2, CLUSTER_ID);

        assertEquals(Verdict.RECOVERY_NOT_OBSERVED, result.verdict());
        assertEquals(Outcome.NOT_OBSERVED,
                check(result, "RECOVERY_TRANSITION_OBSERVED").outcome());
    }

    @Test
    void leaderOutsideIsrProvesRecoveryFailureButNotDataLoss() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(2, Set.of(1, 2, 3), Set.of(1, 3)));
        VerdictResult result = decide(snapshots, timeline(CLUSTER_ID, snapshots), true, 2, CLUSTER_ID);

        assertEquals(Verdict.RECOVERY_FAILURE, result.verdict());
        assertEquals(DataIntegrityVerdict.NOT_ASSESSED, result.dataIntegrityVerdict());
        assertEquals(Outcome.VIOLATION_PROVEN,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
        assertEquals(List.of("METADATA_FINAL_LEADER_IN_ISR"),
                result.provenRecoveryFailureCheckIds());
        assertEquals(List.of(
                        "investigation:" + INVESTIGATION_ID + "/observation:1/partition:orders:0"),
                check(result, "METADATA_FINAL_LEADER_IN_ISR").evidenceRefs());
    }

    @Test
    void missingFinalLeaderIsInconclusiveWithoutAnApprovedRecoveryDeadline() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(null, Set.of(1, 2, 3), Set.of(1, 2, 3)));
        VerdictResult result = decide(snapshots, timeline(CLUSTER_ID, snapshots), true, 2, CLUSTER_ID);

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_PRESENT").outcome());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
    }

    @Test
    void hashVerificationFailurePreventsMetadataFromProvingRecoveryFailure() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(2, Set.of(1, 2, 3), Set.of(1, 3)));
        VerdictResult result = decide(snapshots, timeline(CLUSTER_ID, snapshots), false, 2, CLUSTER_ID);

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "EVIDENCE_CAPTURE_COMPLETED").outcome());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
        assertEquals(List.of(), result.provenRecoveryFailureCheckIds());
    }

    @Test
    void clusterIdentityMismatchPreventsMetadataFromProvingRecoveryFailure() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(2, Set.of(1, 2, 3), Set.of(1, 3)));
        VerdictResult result = decide(
                snapshots, timeline(CLUSTER_ID, snapshots), true, 2, "different-cluster");

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "EVIDENCE_CLUSTER_IDENTITY_STABLE").outcome());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
        assertEquals(List.of(), result.provenRecoveryFailureCheckIds());
    }

    @Test
    void externalRecordEvidenceProducesIndependentIntegrityVerdict() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(1, Set.of(1, 2, 3), Set.of(1, 2, 3)));
        LoadedRecordIntegrityEvidence recordEvidence = new LoadedRecordIntegrityEvidence(
                new RecordIntegrityEvidence(
                        1,
                        CLUSTER_ID,
                        "run-004",
                        new RecordIntegrityEvidence.ProducerAcknowledgementSource(
                                "producer-ledger", true,
                                List.of(new RecordIntegrityEvidence.ProducerRecordOutcome(
                                        "record-001", "a".repeat(64),
                                        RecordIntegrityEvidence.ProducerOutcome.ACKNOWLEDGED,
                                        "orders", 0, 11L))),
                        new RecordIntegrityEvidence.PostRecoveryReadbackSource(
                                "independent-readback", true,
                                List.of(new RecordIntegrityEvidence.ObservedRecord(
                                        "record-001", "a".repeat(64), "orders", 0, 11L)))),
                "c".repeat(64));

        List<CheckResult> checks = new RecoveryEvidenceEvaluator().evaluate(
                INVESTIGATION_ID,
                CLUSTER_ID,
                true,
                true,
                2,
                snapshots,
                timeline(CLUSTER_ID, snapshots),
                recordEvidence);
        VerdictResult result = VerdictEngine.decide(checks);

        assertEquals(Verdict.RECOVERY_NOT_OBSERVED, result.verdict());
        assertEquals(DataIntegrityVerdict.DATA_INTEGRITY_VALIDATED,
                result.dataIntegrityVerdict());
        assertEquals(Outcome.PASS,
                check(result, "RECORD_ACKNOWLEDGEMENTS_PRESERVED").outcome());
    }

    @Test
    void incompleteObservationCoveragePreventsMetadataFromProvingRecoveryFailure() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID,
                new PartitionMetadataSnapshot(2, Set.of(1, 2, 3), Set.of(1, 3)));
        VerdictResult result = decide(snapshots, timeline(CLUSTER_ID, snapshots), true, 3, CLUSTER_ID);

        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "EVIDENCE_OBSERVATION_COVERAGE").outcome());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
        assertEquals(List.of(), result.provenRecoveryFailureCheckIds());
    }

    @Test
    void unclassifiedMetadataChangeBlocksPositiveRecoveryProof() {
        List<ClusterMetadataSnapshot> changed = List.of(
                new ClusterMetadataSnapshot(CLUSTER_ID, FIRST_AT, Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 2, 3), Set.of(1, 2, 3)))),
                new ClusterMetadataSnapshot(CLUSTER_ID, FINAL_AT, Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 3), Set.of(1, 3)))));
        RecoveryTimeline changedTimeline = new RecoveryTimelineReconstructor().reconstruct(changed);
        VerdictResult result = decide(changed, changedTimeline, true, 2, CLUSTER_ID);

        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "UNCLASSIFIED_METADATA_CHANGE").outcome());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
    }

    @Test
    void provenInvariantViolationRetainsPrecedenceWithUnclassifiedChange() {
        List<ClusterMetadataSnapshot> changed = List.of(
                new ClusterMetadataSnapshot(CLUSTER_ID, FIRST_AT, Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                1, Set.of(1, 2, 3), Set.of(1, 2, 3))),
                        Map.of(1, "rack-a")),
                new ClusterMetadataSnapshot(CLUSTER_ID, FINAL_AT, Set.of(1, 2, 3),
                        Map.of(PARTITION, new PartitionMetadataSnapshot(
                                2, Set.of(1, 2, 3), Set.of(1, 3))),
                        Map.of(1, "rack-b")));
        RecoveryTimeline changedTimeline = new RecoveryTimelineReconstructor().reconstruct(changed);
        VerdictResult result = decide(changed, changedTimeline, true, 2, CLUSTER_ID);

        assertEquals(Outcome.VIOLATION_PROVEN,
                check(result, "METADATA_FINAL_LEADER_IN_ISR").outcome());
        assertEquals(Verdict.RECOVERY_FAILURE, result.verdict());
    }

    @Test
    void pollFailureMakesDependentChecksInconclusive() {
        List<ClusterMetadataSnapshot> snapshots = snapshots(
                CLUSTER_ID, new PartitionMetadataSnapshot(1, Set.of(1, 2, 3), Set.of(1, 2, 3)));
        ObservationPollAttempt failed = new ObservationPollAttempt(0, FIRST_AT,
                FIRST_AT.plusMillis(10), ObservationPollAttempt.Status.FAILED, null,
                List.of(new ObservationSourceResult("metadata",
                        ObservationSourceResult.Status.FAILED, null, "timeout")),
                null, "timeout");
        ObservationPollAttempt complete = new ObservationPollAttempt(1, FINAL_AT,
                FINAL_AT.plusMillis(10), ObservationPollAttempt.Status.COMPLETE, FINAL_AT,
                List.of(new ObservationSourceResult("cluster",
                        ObservationSourceResult.Status.COMPLETE, "cluster-ref", null)),
                "observation:1", null);
        List<CheckResult> checks = new RecoveryEvidenceEvaluator().evaluateWithObservationAttempts(
                INVESTIGATION_ID, CLUSTER_ID, true, true, 2, snapshots,
                timeline(CLUSTER_ID, snapshots), null, List.of(failed, complete),
                new ObservationGapPolicy(null, null), FINAL_AT.plusSeconds(1));
        VerdictResult result = VerdictEngine.decide(checks);

        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "EVIDENCE_OBSERVATION_GAPS").outcome());
        assertEquals(Outcome.INCONCLUSIVE,
                check(result, "METADATA_FINAL_LEADER_PRESENT").outcome());
        assertEquals(Verdict.INCONCLUSIVE, result.verdict());
    }

    private static VerdictResult decide(
            List<ClusterMetadataSnapshot> snapshots,
            RecoveryTimeline timeline,
            boolean evidenceIntegrityVerified,
            int expectedObservationCount,
            String expectedClusterId) {
        List<CheckResult> checks = new RecoveryEvidenceEvaluator().evaluate(
                INVESTIGATION_ID,
                expectedClusterId,
                true,
                evidenceIntegrityVerified,
                expectedObservationCount,
                snapshots,
                timeline);
        return VerdictEngine.decide(checks);
    }

    private static CheckEvaluation check(VerdictResult result, String checkId) {
        return result.checkEvaluations().stream()
                .filter(evaluation -> evaluation.checkId().equals(checkId))
                .findFirst()
                .orElseThrow();
    }

    private static List<ClusterMetadataSnapshot> snapshots(
            String clusterId,
            PartitionMetadataSnapshot finalPartition) {
        ClusterMetadataSnapshot first = new ClusterMetadataSnapshot(
                clusterId,
                FIRST_AT,
                Set.of(1, 2, 3),
                Map.of(PARTITION, new PartitionMetadataSnapshot(
                        1, Set.of(1, 2, 3), Set.of(1, 2, 3))));
        ClusterMetadataSnapshot last = new ClusterMetadataSnapshot(
                clusterId,
                FINAL_AT,
                Set.of(1, 2, 3),
                Map.of(PARTITION, finalPartition));
        return List.of(first, last);
    }

    private static RecoveryTimeline timeline(
            String clusterId,
            List<ClusterMetadataSnapshot> snapshots) {
        List<RecoveryTimelineEntry> entries = List.of(
                new RecoveryTimelineEntry(
                        1, 0, snapshots.get(0).observedAt(), null,
                        TimelineEntryType.SNAPSHOT,
                        TimelineOrderingConfidence.OBSERVED_ORDER,
                        snapshots.get(0), null),
                new RecoveryTimelineEntry(
                        2, 1, snapshots.get(1).observedAt(), null,
                        TimelineEntryType.SNAPSHOT,
                        TimelineOrderingConfidence.OBSERVED_ORDER,
                        snapshots.get(1), null));
        return new RecoveryTimeline(clusterId, entries);
    }
}
