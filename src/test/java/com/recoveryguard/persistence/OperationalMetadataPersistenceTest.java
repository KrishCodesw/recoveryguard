package com.recoveryguard.persistence;

import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.ReassignmentEvidence;
import com.recoveryguard.evidence.ReplicaLogDirectoryEvidence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class OperationalMetadataPersistenceTest {
    @TempDir
    Path tempDir;

    @Test
    void persistsAndReloadsReassignmentAndLogDirectoryEvidence() {
        Instant at = Instant.parse("2027-01-01T10:00:00Z");
        ReassignmentEvidence reassignments = ReassignmentEvidence.collected(at, Map.of(
                new PartitionRef("orders", 0),
                new ReassignmentEvidence.ReplicaReassignment(Set.of(1, 2, 3), Set.of(3), Set.of(1))));
        ReplicaLogDirectoryEvidence logs = ReplicaLogDirectoryEvidence.collected(at, Map.of(
                1, ReplicaLogDirectoryEvidence.BrokerLogDirectory.collected(1, Map.of(
                        "/data", new ReplicaLogDirectoryEvidence.LogDirectory(
                                "/data", false, null,
                                Map.of(new PartitionRef("orders", 0),
                                        new ReplicaLogDirectoryEvidence.ReplicaLogState(2048L, 5L, true)),
                                10_000L, 8_000L)))));
        ClusterMetadataSnapshot snapshot = new ClusterMetadataSnapshot(
                "cluster-1", at, Set.of(1), Map.of(), Map.of(),
                FeatureMetadataEvidence.unavailable(at, "not collected"),
                MetadataQuorumEvidence.unavailable(at, "not collected"),
                reassignments, logs);
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(tempDir.resolve("evidence.db"), "test");
        store.initialize();
        UUID investigationId = store.createInvestigation("cluster-1", at);
        store.appendObservation(investigationId, 0, snapshot);
        store.verifyIntegrity(investigationId);

        ClusterMetadataSnapshot loaded = store.loadObservations(investigationId).get(0);
        assertEquals(reassignments, loaded.reassignmentEvidence());
        assertEquals(logs, loaded.logDirectoryEvidence());
        assertEquals(6, store.findInvestigation(investigationId).schemaVersion());
    }

    @Test
    void decodesOlderSnapshotPayloadAsUnavailableOperationalEvidence() throws Exception {
        EvidenceJsonCodec codec = new EvidenceJsonCodec();
        String legacy = """
                {"clusterId":"cluster-1","observedAt":"2027-01-01T10:00:00Z",
                 "brokerIds":[1],"partitions":[],"brokerRacks":[],
                 "featureMetadata":null,"quorumMetadata":null}
                """;
        ClusterMetadataSnapshot snapshot = codec.decodeSnapshot(legacy);
        assertEquals(ReassignmentEvidence.CollectionStatus.UNAVAILABLE,
                snapshot.reassignmentEvidence().status());
        assertNull(snapshot.reassignmentEvidence().reassignments());
        assertNotNull(snapshot.reassignmentEvidence().detail());
        assertEquals(ReplicaLogDirectoryEvidence.CollectionStatus.UNAVAILABLE,
                snapshot.logDirectoryEvidence().status());
        assertNull(snapshot.logDirectoryEvidence().brokers());
        assertNotNull(snapshot.logDirectoryEvidence().detail());
    }
}
