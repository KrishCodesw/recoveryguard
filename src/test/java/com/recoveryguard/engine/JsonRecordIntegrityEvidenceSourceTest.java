package com.recoveryguard.engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonRecordIntegrityEvidenceSourceTest {

    @TempDir
    Path tempDir;

    @Test
    void loadsVersionedBundleAndHashesExactSourceBytes() throws Exception {
        RecordIntegrityEvidence evidence = sampleEvidence();
        Path path = tempDir.resolve("record-evidence.json");
        byte[] bytes = new com.fasterxml.jackson.databind.ObjectMapper()
                .writeValueAsBytes(evidence);
        Files.write(path, bytes);

        LoadedRecordIntegrityEvidence loaded =
                new JsonRecordIntegrityEvidenceSource().load(path);

        assertEquals(evidence, loaded.evidence());
        assertEquals(sha256(bytes), loaded.documentSha256());
        assertEquals(64, loaded.documentSha256().length());
    }

    @Test
    void rejectsMissingEvidenceFile() {
        JsonRecordIntegrityEvidenceSource source = new JsonRecordIntegrityEvidenceSource();

        assertThrows(IOException.class,
                () -> source.load(tempDir.resolve("missing.json")));
    }

    @Test
    void rejectsMalformedEvidenceFile() throws Exception {
        Path path = tempDir.resolve("invalid.json");
        Files.writeString(path, "{not-json");

        assertThrows(IOException.class,
                () -> new JsonRecordIntegrityEvidenceSource().load(path));
    }

    @Test
    void rejectsUnsupportedEvidenceSchema() throws Exception {
        Path path = tempDir.resolve("unsupported-schema.json");
        Files.writeString(path, """
                {
                  "schemaVersion": 2,
                  "clusterId": "cluster-1",
                  "runId": "run-1",
                  "producerAcknowledgements": {
                    "sourceId": "producer",
                    "complete": true,
                    "outcomes": []
                  },
                  "postRecoveryReadback": {
                    "sourceId": "readback",
                    "complete": true,
                    "records": []
                  }
                }
                """);

        assertThrows(IOException.class,
                () -> new JsonRecordIntegrityEvidenceSource().load(path));
    }

    @Test
    void rejectsReadbackRecordWithoutPartition() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper mapper =
                new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.node.ObjectNode root =
                (com.fasterxml.jackson.databind.node.ObjectNode) mapper.valueToTree(sampleEvidence());
        ((com.fasterxml.jackson.databind.node.ObjectNode) root
                .path("postRecoveryReadback").path("records").get(0)).remove("partition");
        Path path = tempDir.resolve("missing-partition.json");
        mapper.writeValue(path.toFile(), root);

        assertThrows(IOException.class,
                () -> new JsonRecordIntegrityEvidenceSource().load(path));
    }

    @Test
    void rejectsReadbackRecordWithoutOffset() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper mapper =
                new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.node.ObjectNode root =
                (com.fasterxml.jackson.databind.node.ObjectNode) mapper.valueToTree(sampleEvidence());
        ((com.fasterxml.jackson.databind.node.ObjectNode) root
                .path("postRecoveryReadback").path("records").get(0)).remove("offset");
        Path path = tempDir.resolve("missing-offset.json");
        mapper.writeValue(path.toFile(), root);

        assertThrows(IOException.class,
                () -> new JsonRecordIntegrityEvidenceSource().load(path));
    }

    @Test
    void rejectsBundleLargerThanConfiguredLimit() throws Exception {
        Path path = tempDir.resolve("oversized.json");
        try (var output = Files.newOutputStream(path)) {
            output.write(new byte[64 * 1024 * 1024 + 1]);
        }

        IOException exception = assertThrows(IOException.class,
                () -> new JsonRecordIntegrityEvidenceSource().load(path));
        assertTrue(exception.getMessage().contains("64 MiB"));
    }

    private static RecordIntegrityEvidence sampleEvidence() {
        String hash = "a".repeat(64);
        return new RecordIntegrityEvidence(
                1,
                "cluster-1",
                "run-1",
                new RecordIntegrityEvidence.ProducerAcknowledgementSource(
                        "producer-ledger", true,
                        List.of(new RecordIntegrityEvidence.ProducerRecordOutcome(
                                "record-1", hash,
                                RecordIntegrityEvidence.ProducerOutcome.ACKNOWLEDGED,
                                "orders", 0, 7L))),
                new RecordIntegrityEvidence.PostRecoveryReadbackSource(
                        "independent-readback", true,
                        List.of(new RecordIntegrityEvidence.ObservedRecord(
                                "record-1", hash, "orders", 0, 7L))));
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
