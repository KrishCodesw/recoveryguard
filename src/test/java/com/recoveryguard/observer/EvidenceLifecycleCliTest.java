package com.recoveryguard.observer;

import com.recoveryguard.engine.ExitCodes;
import com.recoveryguard.evidence.ClusterMetadataSnapshot;
import com.recoveryguard.evidence.FeatureMetadataEvidence;
import com.recoveryguard.evidence.MetadataQuorumEvidence;
import com.recoveryguard.evidence.PartitionMetadataSnapshot;
import com.recoveryguard.evidence.PartitionRef;
import com.recoveryguard.evidence.RecoveryTimeline;
import com.recoveryguard.evidence.RecoveryTimelineReconstructor;
import com.recoveryguard.persistence.AuditEvent;
import com.recoveryguard.persistence.InvestigationStatus;
import com.recoveryguard.persistence.SQLiteEvidenceStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class EvidenceLifecycleCliTest {
    @TempDir
    Path tempDir;

    private static final Instant T0 = Instant.parse("2027-01-01T10:00:00Z");

    @Test
    void rolePolicyDeniesUnauthorizedActionsAndRecordsAuditDenial() throws Exception {
        Fixture fixture = fixture();
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        Path export = tempDir.resolve("denied.json");

        int denied = EvidenceLifecycleMain.run(new String[]{
                "export", "--database", fixture.database.toString(),
                "--investigation", fixture.investigationId.toString(),
                "--output", export.toString(), "--role", "VIEWER"
        }, new PrintStream(output), new PrintStream(error));

        assertEquals(ExitCodes.INVALID_INPUT, denied);
        assertTrue(error.toString().contains("Access denied"));
        assertFalse(Files.exists(export));
        assertTrue(fixture.store.listAuditEvents().stream().anyMatch(event ->
                event.action() == AuditEvent.AuditAction.AUTHORIZATION_DENIED
                        && event.outcome() == AuditEvent.AuditOutcome.DENIED));

        output.reset();
        error.reset();
        int viewerAudit = EvidenceLifecycleMain.run(new String[]{
                "audit", "--database", fixture.database.toString(), "--role", "VIEWER"
        }, new PrintStream(output), new PrintStream(error));
        assertEquals(0, viewerAudit);
        assertTrue(output.toString().contains("AUTHORIZATION_DENIED"));
    }

    @Test
    void operatorExportsAndVerifiesWhileAdminDeletesAndRestores() throws Exception {
        Fixture fixture = fixture();
        Path export = tempDir.resolve("export.json");
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "export", "--database", fixture.database.toString(),
                "--investigation", fixture.investigationId.toString(),
                "--output", export.toString(), "--role", "OPERATOR", "--actor", "alice"
        }, new PrintStream(output), new PrintStream(error)));
        assertTrue(Files.isRegularFile(export));
        String exportOutput = output.toString(StandardCharsets.UTF_8);
        assertTrue(exportOutput.contains("Verified export written"));
        assertTrue(exportOutput.contains("manifest.sha256="));

        output.reset();
        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "verify-export", "--input", export.toString(), "--role", "VIEWER"
        }, new PrintStream(output), new PrintStream(error)));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("Export verified"));

        Path backup = tempDir.resolve("backup.db");
        output.reset();
        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "backup", "--database", fixture.database.toString(),
                "--output", backup.toString(), "--role", "OPERATOR"
        }, new PrintStream(output), new PrintStream(error)));
        assertTrue(Files.isRegularFile(backup));

        output.reset();
        error.reset();
        int operatorDelete = EvidenceLifecycleMain.run(new String[]{
                "delete", "--database", fixture.database.toString(),
                "--investigation", fixture.investigationId.toString(), "--role", "OPERATOR"
        }, new PrintStream(output), new PrintStream(error));
        assertEquals(ExitCodes.INVALID_INPUT, operatorDelete);
        assertEquals(InvestigationStatus.COMPLETED,
                fixture.store.findInvestigation(fixture.investigationId).status());

        output.reset();
        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "delete", "--database", fixture.database.toString(),
                "--investigation", fixture.investigationId.toString(),
                "--role", "ADMIN", "--actor", "bob"
        }, new PrintStream(output), new PrintStream(error)));
        assertTrue(fixture.store.listAuditEvents().stream().anyMatch(event ->
                event.action() == AuditEvent.AuditAction.DELETE && "bob".equals(event.actor())));

        output.reset();
        Path restored = tempDir.resolve("restored.db");
        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "restore", "--database", restored.toString(), "--input", backup.toString(),
                "--role", "ADMIN", "--actor", "bob"
        }, new PrintStream(output), new PrintStream(error)));
        SQLiteEvidenceStore restoredStore = new SQLiteEvidenceStore(restored, "0.1.0-SNAPSHOT");
        assertNotNull(restoredStore.findInvestigation(fixture.investigationId));
    }

    @Test
    void encryptedExportAndImportRoundTripThroughCli() throws Exception {
        Fixture fixture = fixture();
        Path keyFile = tempDir.resolve("key.txt");
        Files.writeString(keyFile, "file-backed-strong-passphrase\n");
        Path export = tempDir.resolve("encrypted.rgx");
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();

        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "export", "--database", fixture.database.toString(),
                "--investigation", fixture.investigationId.toString(),
                "--output", export.toString(), "--key-file", keyFile.toString(),
                "--role", "OPERATOR"
        }, new PrintStream(output), new PrintStream(error)));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("encrypted=true"));
        assertFalse(Files.readString(export, StandardCharsets.ISO_8859_1).contains("cluster-1"));

        Path target = tempDir.resolve("imported.db");
        output.reset();
        assertEquals(0, EvidenceLifecycleMain.run(new String[]{
                "import-export", "--database", target.toString(),
                "--input", export.toString(), "--key-file", keyFile.toString(),
                "--role", "ADMIN"
        }, new PrintStream(output), new PrintStream(error)));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("Imported and verified"));

        output.reset();
        error.reset();
        int missingKey = EvidenceLifecycleMain.run(new String[]{
                "verify-export", "--input", export.toString(), "--role", "VIEWER"
        }, new PrintStream(output), new PrintStream(error));
        assertEquals(ExitCodes.INVALID_INPUT, missingKey);
        assertFalse(error.toString().contains("file-backed-strong-passphrase"));
    }

    @Test
    void configurationErrorsDoNotLeakSecretValuesInCliDiagnostics() throws Exception {
        Path config = tempDir.resolve("client.properties");
        String secret = "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"observer\" password=\"cli-secret-value\";";
        Files.writeString(config, "security.protocol=SASL_SSL\n"
                + "sasl.mechanism=PLAIN\n"
                + "sasl.jaas.config=" + secret + "\n");
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int exit = ClusterInfoMain.run(new String[]{
                "--bootstrap-server", "localhost:9092", "--client-config", config.toString()
        }, new PrintStream(output), new PrintStream(error));
        assertEquals(2, exit);
        assertTrue(error.toString().contains("Invalid Kafka client config"));
        assertFalse(error.toString().contains("cli-secret-value"));
    }

    private Fixture fixture() throws Exception {
        Path database = tempDir.resolve("evidence.db");
        SQLiteEvidenceStore store = new SQLiteEvidenceStore(database, "0.1.0-SNAPSHOT");
        store.initialize();
        UUID captureId = UUID.randomUUID();
        UUID investigationId = store.createInvestigation(captureId, 2, "cluster-1", T0);
        ClusterMetadataSnapshot snapshot = snapshot(T0, 1);
        ClusterMetadataSnapshot second = snapshot(T0.plusSeconds(10), 2);
        store.appendObservation(investigationId, 0, snapshot);
        store.appendObservation(investigationId, 1, second);
        RecoveryTimeline timeline = new RecoveryTimelineReconstructor()
                .reconstruct(List.of(snapshot, second));
        store.persistTimeline(investigationId, timeline);
        store.completeInvestigation(investigationId, T0.plusSeconds(10));
        return new Fixture(database, store, investigationId);
    }

    private static ClusterMetadataSnapshot snapshot(Instant at, int leader) {
        PartitionMetadataSnapshot partition = new PartitionMetadataSnapshot(
                leader, Set.of(1, 2), Set.of(1, 2));
        return new ClusterMetadataSnapshot("cluster-1", at, Set.of(1, 2),
                Map.of(new PartitionRef("orders", 0), partition),
                Map.of(1, "rack-a", 2, "rack-b"),
                FeatureMetadataEvidence.unavailable(at, "not requested"),
                MetadataQuorumEvidence.unavailable(at, "not requested"));
    }

    private record Fixture(Path database, SQLiteEvidenceStore store, UUID investigationId) { }
}
