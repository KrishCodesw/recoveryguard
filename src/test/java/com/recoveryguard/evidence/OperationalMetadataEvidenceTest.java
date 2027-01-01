package com.recoveryguard.evidence;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class OperationalMetadataEvidenceTest {
    private static final Instant BEFORE = Instant.parse("2027-01-01T10:00:00Z");
    private static final Instant AFTER = BEFORE.plusSeconds(10);

    @Test
    void collectsAndValidatesEvidenceStates() {
        ReassignmentEvidence collected = ReassignmentEvidence.collected(BEFORE, Map.of());
        assertEquals(ReassignmentEvidence.CollectionStatus.COLLECTED, collected.status());
        assertTrue(collected.reassignments().isEmpty());

        ReassignmentEvidence unsupported = ReassignmentEvidence.unsupported(BEFORE, "unsupported");
        assertNull(unsupported.reassignments());
        assertThrows(IllegalArgumentException.class,
                () -> new ReassignmentEvidence(BEFORE, ReassignmentEvidence.CollectionStatus.ERROR,
                        Map.of(), "error"));
        assertThrows(IllegalArgumentException.class,
                () -> new ReassignmentEvidence(BEFORE, ReassignmentEvidence.CollectionStatus.COLLECTED,
                        null, null));

        ReplicaLogDirectoryEvidence.BrokerLogDirectory broker =
                ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(1, Map.of(
                        "/data", new ReplicaLogDirectoryEvidence.LogDirectory(
                                "/data", false, null, Map.of(), null, null)));
        ReplicaLogDirectoryEvidence logs = ReplicaLogDirectoryEvidence.collected(BEFORE, Map.of(1, broker));
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.COLLECTED, logs.status());
        assertThrows(IllegalArgumentException.class,
                () -> new ReplicaLogDirectoryEvidence(BEFORE,
                        ReplicaLogDirectoryEvidence.CollectionStatus.PARTIAL, Map.of(1, broker), null),
                "partial status requires a failed broker or offline directory");
        assertThrows(IllegalArgumentException.class,
                () -> new ReplicaLogDirectoryEvidence.ReplicaLogState(10, -1L, false));
    }

    @Test
    void comparatorReportsDeterministicDeltasOnlyForComparableScope() {
        ReassignmentEvidence beforeAssignments = ReassignmentEvidence.collected(BEFORE, Map.of(
                new PartitionRef("orders", 0),
                new ReassignmentEvidence.ReplicaReassignment(Set.of(1, 2), Set.of(2), Set.of(1))));
        ReassignmentEvidence afterAssignments = ReassignmentEvidence.collected(AFTER, Map.of());
        ReplicaLogDirectoryEvidence.BrokerLogDirectory beforeBroker =
                ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(1, Map.of(
                        "/data", new ReplicaLogDirectoryEvidence.LogDirectory(
                                "/data", false, null, Map.of(), null, null)));
        ReplicaLogDirectoryEvidence.BrokerLogDirectory afterBroker =
                ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(1, Map.of(
                        "/data", new ReplicaLogDirectoryEvidence.LogDirectory(
                                "/data", true, "KafkaStorageException: offline",
                                Map.of(), null, null)));
        ClusterMetadataSnapshot before = snapshot(BEFORE, beforeAssignments,
                ReplicaLogDirectoryEvidence.collected(BEFORE, Map.of(1, beforeBroker)));
        ClusterMetadataSnapshot after = snapshot(AFTER, afterAssignments,
                ReplicaLogDirectoryEvidence.partial(AFTER, Map.of(1, afterBroker), "offline directory"));

        OperationalMetadataComparator.Result result =
                OperationalMetadataComparator.compare(before, after);

        assertTrue(result.reassignmentComparable());
        assertTrue(result.logDirectoryComparable());
        assertEquals(1, result.reassignmentDeltas().size());
        assertNull(result.reassignmentDeltas().get(0).after());
        assertEquals(1, result.logDirectoryDeltas().size());
        assertTrue(result.logDirectoryDeltas().get(0).after().offline());
        assertTrue(result.hasChanges());
    }

    @Test
    void comparatorSkipsUnknownOrDifferentScopeInsteadOfInferringTransitions() {
        ClusterMetadataSnapshot before = snapshot(BEFORE,
                ReassignmentEvidence.collected(BEFORE, Map.of()),
                ReplicaLogDirectoryEvidence.collected(BEFORE, Map.of(
                        1, ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(1, Map.of()))));
        ClusterMetadataSnapshot after = snapshot(AFTER,
                ReassignmentEvidence.error(AFTER, "timeout"),
                ReplicaLogDirectoryEvidence.collected(AFTER, Map.of(
                        1, ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(1, Map.of()),
                        2, ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(2, Map.of()))));

        OperationalMetadataComparator.Result result =
                OperationalMetadataComparator.compare(before, after);

        assertFalse(result.reassignmentComparable());
        assertFalse(result.logDirectoryComparable());
        assertFalse(result.hasChanges());
        assertEquals(2, result.limitations().size());
    }

    private static ClusterMetadataSnapshot snapshot(Instant at, ReassignmentEvidence reassignments,
                                                     ReplicaLogDirectoryEvidence logDirectories) {
        return new ClusterMetadataSnapshot("cluster-1", at, Set.of(1, 2), Map.of(),
                Map.of(), FeatureMetadataEvidence.unavailable(at, "not collected"),
                MetadataQuorumEvidence.unavailable(at, "not collected"),
                reassignments, logDirectories);
    }
}
