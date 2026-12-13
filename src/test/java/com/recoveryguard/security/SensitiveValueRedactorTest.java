package com.recoveryguard.security;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SensitiveValueRedactorTest {
    @Test
    void redactsSaslJaasPasswordAndKeystoreSettings() {
        assertEquals("<redacted>", SensitiveValueRedactor.redactConfigValue("sasl.jaas.config",
                "PlainLoginModule required username=\"alice\" password=\"jaas-secret\";"));
        assertEquals("<redacted>", SensitiveValueRedactor.redactConfigValue("ssl.keystore.location", "/secure/client.p12"));
        assertEquals("<redacted>", SensitiveValueRedactor.redactConfigValue("ssl.keystore.password", "store-secret"));
        assertEquals("<redacted>", SensitiveValueRedactor.redactConfigValue("ssl.truststore.location", "/secure/truststore.p12"));
        assertEquals("<redacted>", SensitiveValueRedactor.redactConfigValue("ssl.key.password", "key-secret"));
    }

    @Test
    void retainsNonSensitiveValues() {
        assertEquals("3", SensitiveValueRedactor.redactConfigValue("min.insync.replicas", "3"));
    }

    @Test
    void redactsSecretAssignmentsEmbeddedInDiagnostics() {
        String diagnostic = "sasl.jaas.config=module required username=\"u\" password=\"never-print\"; ssl.keystore.password=store-secret";
        String safe = SensitiveValueRedactor.redactText(diagnostic);
        assertFalse(safe.contains("never-print"));
        assertFalse(safe.contains("store-secret"));
        assertTrue(safe.contains("<redacted>"));
    }
}
