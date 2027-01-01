package com.recoveryguard.security;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/**
 * Loads, resolves, and validates Kafka client properties for the read-only
 * Observer. Sensitive values must be supplied by {@code env:VARIABLE} or
 * {@code file:/path} indirection; literal credentials are rejected so secrets
 * do not appear in configuration files, command arguments, or diagnostics.
 */
public final class KafkaClientProperties {
    public static final String ENV_PREFIX = "env:";
    public static final String FILE_PREFIX = "file:";
    private static final Set<String> SUPPORTED_PROTOCOLS =
            Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final Set<String> SUPPORTED_MECHANISMS =
            Set.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");

    private KafkaClientProperties() { }

    /** Resolves environment variable names. Tests inject a deterministic lookup. */
    @FunctionalInterface
    public interface SecretLookup {
        String lookup(String environmentVariableName);
    }

    public static Properties load(Path configPath) {
        return load(configPath, System::getenv);
    }

    public static Properties load(Path configPath, SecretLookup environment) {
        if (configPath == null) {
            throw new IllegalArgumentException("client config path is required");
        }
        Properties raw = new Properties();
        try (InputStream input = Files.newInputStream(configPath)) {
            raw.load(input);
        } catch (IOException exception) {
            throw new IllegalArgumentException("Could not read Kafka client config: " + configPath);
        }
        return resolve(raw, environment);
    }

    /** Resolves secret indirection and validates the security-related settings. */
    public static Properties resolve(Properties raw, SecretLookup environment) {
        if (raw == null) {
            throw new IllegalArgumentException("Kafka client properties are required");
        }
        SecretLookup lookup = environment == null ? System::getenv : environment;
        Properties resolved = new Properties();
        List<String> keys = new ArrayList<>(new TreeSet<>(raw.stringPropertyNames()));
        for (String key : keys) {
            String value = raw.getProperty(key);
            String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
            if (value != null && value.startsWith(ENV_PREFIX)) {
                String variable = value.substring(ENV_PREFIX.length()).trim();
                if (variable.isEmpty()) {
                    throw new IllegalArgumentException(
                            "secret environment variable name is missing for " + key);
                }
                String secret = lookup.lookup(variable);
                if (secret == null || secret.isEmpty()) {
                    throw new IllegalArgumentException(
                            "required secret environment variable is not set: " + variable);
                }
                resolved.setProperty(key, secret);
            } else if (value != null && value.startsWith(FILE_PREFIX)) {
                String pathText = value.substring(FILE_PREFIX.length()).trim();
                if (pathText.isEmpty()) {
                    throw new IllegalArgumentException(
                            "secret file path is missing for " + key);
                }
                Path path = Path.of(pathText);
                try {
                    String secret = Files.readString(path, StandardCharsets.UTF_8)
                            .replaceAll("[\\r\\n]+$", "");
                    if (secret.isEmpty()) {
                        throw new IllegalArgumentException(
                                "secret file is empty for " + key);
                    }
                    if (requiresSecretIndirection(normalizedKey)
                            && !secret.trim().isEmpty()) {
                        resolved.setProperty(key, secret);
                    } else {
                        resolved.setProperty(key, secret);
                    }
                } catch (IOException exception) {
                    throw new IllegalArgumentException(
                            "Could not read secret file for " + key + ": " + pathText);
                }
            } else {
                if (requiresSecretIndirection(normalizedKey)) {
                    throw new IllegalArgumentException(
                            "sensitive Kafka property " + key
                                    + " must use env:VARIABLE or file:/path secret indirection");
                }
                if (value != null) {
                    resolved.setProperty(key, value);
                }
            }
        }
        validate(resolved);
        return resolved;
    }

    public static Properties resolveForCapture(Path configPath, SecretLookup environment,
                                               String bootstrapServers) {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("bootstrapServers is required");
        }
        Properties properties = configPath == null
                ? new Properties() : load(configPath, environment);
        validate(properties);
        properties.setProperty("bootstrap.servers", bootstrapServers);
        return properties;
    }

    /** Returns true when a property name holds credential material requiring indirection. */
    public static boolean requiresSecretIndirection(String key) {
        if (key == null) return false;
        String normalized = key.trim().toLowerCase(Locale.ROOT);
        return normalized.equals("sasl.jaas.config")
                || normalized.equals("sasl.oauthbearer.config")
                || normalized.equals("ssl.keystore.key")
                || normalized.endsWith(".password")
                || normalized.endsWith(".passwd")
                || normalized.endsWith(".secret")
                || normalized.endsWith(".token");
    }

    public static void validate(Properties properties) {
        if (properties == null) {
            throw new IllegalArgumentException("Kafka client properties are required");
        }
        String protocol = properties.getProperty("security.protocol", "PLAINTEXT")
                .trim().toUpperCase(Locale.ROOT);
        if (!SUPPORTED_PROTOCOLS.contains(protocol)) {
            throw new IllegalArgumentException(
                    "unsupported security.protocol; supported values are PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL");
        }
        boolean hasSasl = hasPrefix(properties, "sasl.");
        boolean hasSsl = hasPrefix(properties, "ssl.");
        if (protocol.equals("PLAINTEXT") && (hasSasl || hasSsl)) {
            throw new IllegalArgumentException(
                    "security.protocol PLAINTEXT conflicts with configured sasl.* or ssl.* properties");
        }
        if (protocol.equals("SSL") && hasSasl) {
            throw new IllegalArgumentException(
                    "security.protocol SSL conflicts with configured sasl.* properties");
        }
        if (protocol.equals("SASL_PLAINTEXT") && hasSsl) {
            throw new IllegalArgumentException(
                    "security.protocol SASL_PLAINTEXT conflicts with configured ssl.* properties");
        }
        if (protocol.equals("SASL_PLAINTEXT") || protocol.equals("SASL_SSL")) {
            String mechanism = properties.getProperty("sasl.mechanism", "")
                    .trim().toUpperCase(Locale.ROOT);
            if (mechanism.isEmpty()) {
                throw new IllegalArgumentException(
                        "sasl.mechanism is required for " + protocol);
            }
            if (!SUPPORTED_MECHANISMS.contains(mechanism)) {
                throw new IllegalArgumentException(
                        "unsupported sasl.mechanism; validated mechanisms are PLAIN, SCRAM-SHA-256, SCRAM-SHA-512");
            }
            String jaas = properties.getProperty("sasl.jaas.config");
            if (jaas == null || jaas.isBlank()) {
                throw new IllegalArgumentException(
                        "sasl.jaas.config is required for SASL protocols");
            }
        }
    }

    private static boolean hasPrefix(Properties properties, String prefix) {
        for (String key : properties.stringPropertyNames()) {
            if (key.startsWith(prefix)) return true;
        }
        return false;
    }
}
