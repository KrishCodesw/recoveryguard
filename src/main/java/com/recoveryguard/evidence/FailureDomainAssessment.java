package com.recoveryguard.evidence;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Assessment of rack labels against an independently verified mapping.
 * Kafka rack labels alone never produce a verified availability-zone claim.
 */
public record FailureDomainAssessment(
        Status status,
        Map<String, String> rackToFailureDomain,
        List<String> observedRacks,
        List<String> unmappedRacks,
        String detail,
        List<String> evidenceRefs) {

    public enum Status {
        VERIFIED,
        UNVERIFIED_LABEL_ONLY,
        INCOMPLETE_MAPPING
    }

    public FailureDomainAssessment {
        Objects.requireNonNull(status, "status is required");
        rackToFailureDomain = rackToFailureDomain == null ? Map.of()
                : Map.copyOf(rackToFailureDomain);
        observedRacks = List.copyOf(Objects.requireNonNull(observedRacks, "observedRacks are required"));
        unmappedRacks = List.copyOf(Objects.requireNonNull(unmappedRacks, "unmappedRacks are required"));
        if (detail == null || detail.isBlank()) {
            throw new IllegalArgumentException("detail is required");
        }
        evidenceRefs = List.copyOf(Objects.requireNonNull(evidenceRefs, "evidenceRefs are required"));
        if (status == Status.VERIFIED && (!unmappedRacks.isEmpty() || observedRacks.isEmpty())) {
            throw new IllegalArgumentException("verified failure domains require all observed racks mapped");
        }
    }

    public static FailureDomainAssessment assess(
            ClusterMetadataSnapshot snapshot, FailureDomainMapping mapping) {
        Objects.requireNonNull(snapshot, "snapshot is required");
        List<String> observed = snapshot.brokerRacks().values().stream()
                .filter(value -> value != null && !value.isBlank())
                .distinct().sorted().toList();
        List<String> refs = List.of("snapshot:observedAt=" + snapshot.observedAt()
                + "/cluster=" + snapshot.clusterId() + "/rack-evidence");
        if (mapping == null) {
            return new FailureDomainAssessment(Status.UNVERIFIED_LABEL_ONLY, Map.of(),
                    observed, observed,
                    "Kafka rack labels alone do not prove independent physical or cloud failure domains; "
                            + "an authoritative external mapping is required.",
                    refs);
        }
        List<String> unmapped = observed.stream()
                .filter(rack -> !mapping.rackToFailureDomain().containsKey(rack))
                .toList();
        if (!unmapped.isEmpty()) {
            return new FailureDomainAssessment(Status.INCOMPLETE_MAPPING,
                    mapping.rackToFailureDomain(), observed, unmapped,
                    "Verified mapping does not cover observed Kafka rack labels: " + unmapped,
                    refs);
        }
        if (observed.isEmpty()) {
            return new FailureDomainAssessment(Status.UNVERIFIED_LABEL_ONLY,
                    mapping.rackToFailureDomain(), observed, observed,
                    "No Kafka rack labels were observed on broker metadata; failure-domain placement is unverified.",
                    refs);
        }
        return new FailureDomainAssessment(Status.VERIFIED,
                mapping.rackToFailureDomain(), observed, List.of(),
                "Observed rack labels are mapped by authoritative source '" + mapping.authoritativeSource()
                        + "' using method '" + mapping.verificationMethod()
                        + "' verified at " + mapping.verifiedAt() + ".",
                refs);
    }
}
