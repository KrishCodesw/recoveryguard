package com.recoveryguard.evidence;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Externally supplied, authoritative mapping from Kafka rack labels to
 * independently verified failure domains. Kafka rack labels alone are not a
 * verification source and must never be used to construct this record.
 */
public record FailureDomainMapping(
        Map<String, String> rackToFailureDomain,
        String authoritativeSource,
        String verificationMethod,
        Instant verifiedAt) {

    public FailureDomainMapping {
        Objects.requireNonNull(rackToFailureDomain, "rackToFailureDomain is required");
        if (rackToFailureDomain.isEmpty()) {
            throw new IllegalArgumentException("at least one verified rack mapping is required");
        }
        TreeMap<String, String> sorted = new TreeMap<>();
        for (Map.Entry<String, String> entry : rackToFailureDomain.entrySet()) {
            if (entry.getKey() == null || entry.getKey().isBlank()
                    || entry.getValue() == null || entry.getValue().isBlank()) {
                throw new IllegalArgumentException("rack and failure domain values must be non-blank");
            }
            sorted.put(entry.getKey(), entry.getValue());
        }
        rackToFailureDomain = Collections.unmodifiableMap(sorted);
        if (authoritativeSource == null || authoritativeSource.isBlank()) {
            throw new IllegalArgumentException("authoritativeSource is required");
        }
        if (verificationMethod == null || verificationMethod.isBlank()) {
            throw new IllegalArgumentException("verificationMethod is required");
        }
        Objects.requireNonNull(verifiedAt, "verifiedAt is required");
    }

    public static FailureDomainMapping verified(
            Map<String, String> rackToFailureDomain, String authoritativeSource,
            String verificationMethod, Instant verifiedAt) {
        return new FailureDomainMapping(rackToFailureDomain, authoritativeSource,
                verificationMethod, verifiedAt);
    }
}
