package com.recoveryguard.observer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ObserverBenchmarkMainTest {
    @TempDir
    Path tempDir;

    @Test
    void writesRawAndSummaryJsonWithPercentilesAndLimitations() throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        Path out = tempDir.resolve("bench");
        int exit = ObserverBenchmarkMain.run(new String[]{
                "--profile", "small",
                "--output-dir", out.toString(),
                "--observations", "2",
                "--repetitions", "2",
                "--brokers", "3",
                "--topics", "1",
                "--partitions-per-topic", "4",
                "--concurrency", "1,2",
                "--investigations-per-thread", "1"
        }, new PrintStream(output), new PrintStream(error));
        assertEquals(0, exit, error.toString());
        assertTrue(output.toString().contains("synthetic in-process AdminApi"));
        JsonNode summary = new ObjectMapper().readTree(out.resolve("summary.json").toFile());
        assertEquals("observer-synthetic-metadata-benchmark", summary.get("kind").asText());
        assertEquals(2, summary.get("repetitions").asInt());
        assertTrue(summary.get("pollDurationMs").get("p50").isNumber());
        assertTrue(summary.get("pollDurationMs").get("p95").isNumber());
        assertTrue(summary.get("pollDurationMs").get("p99").isNumber());
        assertTrue(summary.has("host"));
        assertTrue(summary.get("limitations").size() >= 3);
        assertTrue(Files.isRegularFile(out.resolve("raw").resolve("repetition-0.json")));
        assertTrue(Files.isRegularFile(out.resolve("summary.md")));
        String markdown = Files.readString(out.resolve("summary.md"));
        assertTrue(markdown.contains("not a substitute") || markdown.contains("Synthetic in-process AdminApi"));
        for (JsonNode level : summary.get("concurrency")) {
            assertTrue(level.has("durationMs"));
            assertEquals(0, level.get("failures").asInt(), "contention should be handled within the busy timeout");
        }
    }

    @Test
    void rejectsInvalidBoundsWithoutRunning() {
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int exit = ObserverBenchmarkMain.run(new String[]{
                "--observations", "1", "--output-dir", tempDir.resolve("bad").toString()
        }, new PrintStream(new ByteArrayOutputStream()), new PrintStream(error));
        assertEquals(30, exit);
        assertTrue(error.toString().contains("--observations must be between 2 and 200"));
        int unknown = ObserverBenchmarkMain.run(new String[]{"--not-an-option"},
                new PrintStream(new ByteArrayOutputStream()), new PrintStream(new ByteArrayOutputStream()));
        assertEquals(30, unknown);
    }
}
