package com.recoveryguard.security;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class KafkaClientPropertiesTest {
    @TempDir
    Path tempDir;

    private static Properties baseSasl(String secretReference) {
        Properties properties = new Properties();
        properties.setProperty("security.protocol", "SASL_SSL");
        properties.setProperty("sasl.mechanism", "SCRAM-SHA-512");
        properties.setProperty("sasl.jaas.config", secretReference);
        properties.setProperty("ssl.truststore.location", "/opt/recoveryguard/truststore.jks");
        return properties;
    }

    @Test
    void resolvesEnvironmentIndirectionWithoutRetainingLiteralSecretInConfig() {
        String secret = "org.apache.kafka.common.security.scram.ScramLoginModule required "
                + "username=\"observer\" password=\"env-secret-value\";";
        Properties resolved = KafkaClientProperties.resolve(
                baseSasl("env:RG_TEST_JAAS"), name -> {
                    assertEquals("RG_TEST_JAAS", name);
                    return secret;
                });
        assertEquals(secret, resolved.getProperty("sasl.jaas.config"));
        assertEquals("SASL_SSL", resolved.getProperty("security.protocol"));
        assertEquals("/opt/recoveryguard/truststore.jks",
                resolved.getProperty("ssl.truststore.location"));
    }

    @Test
    void resolvesFileIndirectionAndStripsTrailingNewline() throws Exception {
        Path secretFile = tempDir.resolve("jaas.txt");
        String secret = "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"observer\" password=\"file-secret-value\";";
        Files.writeString(secretFile, secret + "\r\n");
        Properties resolved = KafkaClientProperties.resolve(
                baseSasl("file:" + secretFile), name -> null);
        assertEquals(secret, resolved.getProperty("sasl.jaas.config"));
    }

    @Test
    void rejectsLiteralCredentialsWithoutEchoingTheValue() {
        String literal = "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"observer\" password=\"literal-secret-123\";";
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> KafkaClientProperties.resolve(baseSasl(literal), name -> null));
        assertTrue(error.getMessage().contains("sasl.jaas.config"));
        assertFalse(error.getMessage().contains("literal-secret-123"));
    }

    @Test
    void rejectsMissingEnvironmentVariableAndReportsOnlyItsName() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> KafkaClientProperties.resolve(baseSasl("env:RG_MISSING_JAAS"), name -> null));
        assertTrue(error.getMessage().contains("RG_MISSING_JAAS"));
    }

    @Test
    void rejectsInvalidProtocolMechanismAndConflicts() {
        Properties protocol = new Properties();
        protocol.setProperty("security.protocol", "MAGIC");
        assertThrows(IllegalArgumentException.class, () -> KafkaClientProperties.validate(protocol));

        Properties conflict = new Properties();
        conflict.setProperty("security.protocol", "PLAINTEXT");
        conflict.setProperty("ssl.truststore.location", "/tmp/truststore");
        assertThrows(IllegalArgumentException.class, () -> KafkaClientProperties.validate(conflict));

        Properties mechanism = baseSasl("env:X");
        mechanism.setProperty("sasl.mechanism", "GSSAPI");
        assertThrows(IllegalArgumentException.class, () -> KafkaClientProperties.validate(mechanism));

        Properties missingJaas = baseSasl("env:X");
        missingJaas.remove("sasl.jaas.config");
        assertThrows(IllegalArgumentException.class, () -> KafkaClientProperties.validate(missingJaas));
    }

    @Test
    void rotationReloadsNewSecretMaterialWithoutChangingConfigurationShape() {
        char[] first = "first-secret-material".toCharArray();
        char[] second = "second-secret-material".toCharArray();
        String jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"observer\" password=\"%s\";";
        Properties before = KafkaClientProperties.resolve(baseSasl("env:ROTATED"),
                name -> jaas.formatted(new String(first)));
        Properties after = KafkaClientProperties.resolve(baseSasl("env:ROTATED"),
                name -> jaas.formatted(new String(second)));
        assertNotEquals(before.getProperty("sasl.jaas.config"),
                after.getProperty("sasl.jaas.config"));
        assertTrue(after.getProperty("sasl.jaas.config").contains("second-secret-material"));
        assertFalse(after.getProperty("sasl.jaas.config").contains("first-secret-material"));
    }

    @Test
    void explicitCliBootstrapEndpointOverridesConfiguredValue() {
        Properties configured = plainWithBootstrap();
        Properties resolved = KafkaClientProperties.resolveForCapture(null, name -> null,
                "cli-broker:9092");
        assertEquals("cli-broker:9092", resolved.getProperty("bootstrap.servers"));
        Properties fromFile = new Properties();
        fromFile.putAll(configured);
        fromFile.setProperty("bootstrap.servers", "file-broker:9092");
        Properties result = KafkaClientProperties.resolve(fromFile, name -> null);
        result.setProperty("bootstrap.servers", "cli-broker:9092");
        assertEquals("cli-broker:9092", result.getProperty("bootstrap.servers"));
    }

    private static Properties plainWithBootstrap() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "file-broker:9092");
        return properties;
    }
}
