package com.recoveryguard.observer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReportSchemaValidatorTest {
    private static String validReport() {
        return """
                {
                  "schemaVersion": 5,
                  "captureId": "d2719c54-5d6e-4b3e-a5a2-67c0d6a73f3d",
                  "investigationId": "d2719c54-5d6e-4b3e-a5a2-67c0d6a73f3d",
                  "clusterId": "cluster-a",
                  "status": "COMPLETED",
                  "startedAt": "2026-12-09T10:00:00Z",
                  "completedAt": "2026-12-09T10:00:10Z",
                  "timeRange": {"start": "2026-12-09T10:00:00Z", "end": "2026-12-09T10:00:10Z"},
                  "productVersion": "0.1.0-SNAPSHOT",
                  "kafkaVersion": "NOT_EXPOSED_BY_KAFKA_ADMIN_API",
                  "scope": {"type": "CLUSTER_METADATA", "topics": ["orders"]},
                  "recoveryVerdict": "RECOVERY_NOT_OBSERVED",
                  "integrityVerdict": "NOT_ASSESSED",
                  "checks": [],
                  "evidenceReferences": [],
                  "limitations": ["Kafka metadata does not prove record integrity."],
                  "observationCount": 2,
                  "timelineEntryCount": 2,
                  "initialBrokerCount": 3,
                  "finalBrokerCount": 3,
                  "initialPartitionCount": 1,
                  "finalPartitionCount": 1,
                  "detectedSignalCounts": {},
                  "evidenceIntegrity": "VERIFIED",
                  "validation": {},
                  "observerHealth": "HEALTHY",
                  "kafkaHealth": "NOT_ASSESSED",
                  "recordsRead": false,
                  "consumerGroupJoined": false,
                  "offsetsCommitted": false,
                  "kafkaStateChanged": false,
                  "pollAttemptCount": 2,
                  "pollAttemptStatusCounts": {"COMPLETE": 2},
                  "observationGapFindings": [],
                  "timeline": []
                }
                """;
    }

    @Test
    void acceptsAValidVersionFiveReport() {
        assertDoesNotThrow(() -> ReportSchemaValidator.validate(validReport()));
    }

    @Test
    void rejectsMissingRequiredFields() {
        assertThrows(Exception.class, () -> ReportSchemaValidator.validate(
                "{\"schemaVersion\":5,\"clusterId\":\"cluster-a\"}"));
    }

    @Test
    void rejectsNumericTimestamps() {
        assertThrows(Exception.class, () -> ReportSchemaValidator.validate(
                validReport().replace("\"startedAt\": \"2026-12-09T10:00:00Z\"",
                        "\"startedAt\": 1796810400")));
    }

    @Test
    void rejectsUnsupportedReportVersions() {
        assertThrows(Exception.class, () -> ReportSchemaValidator.validate(
                validReport().replace("\"schemaVersion\": 5", "\"schemaVersion\": 99")));
    }
}
