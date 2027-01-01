package com.recoveryguard.evidence;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class FailureDomainAssessmentTest {
    private static final Instant T0 = Instant.parse("2027-01-01T10:00:00Z");

    private static ClusterMetadataSnapshot snapshot(Map<Integer, String> racks) {
        return new ClusterMetadataSnapshot("cluster-1", T0, Set.of(1, 2, 3), Map.of(), racks);
    }

    @Test
    void rackLabelsAloneNeverVerifyFailureDomains() {
        FailureDomainAssessment assessment = FailureDomainAssessment.assess(
                snapshot(Map.of(1, "rack-a", 2, "rack-b", 3, "rack-c")), null);
        assertEquals(FailureDomainAssessment.Status.UNVERIFIED_LABEL_ONLY, assessment.status());
        assertTrue(assessment.rackToFailureDomain().isEmpty());
        assertEquals(java.util.List.of("rack-a", "rack-b", "rack-c"), assessment.observedRacks());
        assertTrue(assessment.detail().contains("do not prove independent"));
    }

    @Test
    void authoritativeMappingMustCoverEveryObservedRack() {
        ClusterMetadataSnapshot snapshot = snapshot(Map.of(1, "rack-a", 2, "rack-b"));
        FailureDomainMapping partial = FailureDomainMapping.verified(
                Map.of("rack-a", "zone-1"), "cloud-provider-placement-api",
                "provider metadata + host inventory cross-check", T0);
        FailureDomainAssessment incomplete = FailureDomainAssessment.assess(snapshot, partial);
        assertEquals(FailureDomainAssessment.Status.INCOMPLETE_MAPPING, incomplete.status());
        assertEquals(java.util.List.of("rack-b"), incomplete.unmappedRacks());
        assertEquals(partial.rackToFailureDomain(), incomplete.rackToFailureDomain());

        FailureDomainMapping complete = FailureDomainMapping.verified(
                Map.of("rack-a", "zone-1", "rack-b", "zone-2"),
                "cloud-provider-placement-api",
                "provider metadata + host inventory cross-check", T0);
        FailureDomainAssessment verified = FailureDomainAssessment.assess(snapshot, complete);
        assertEquals(FailureDomainAssessment.Status.VERIFIED, verified.status());
        assertTrue(verified.unmappedRacks().isEmpty());
        assertTrue(verified.detail().contains("cloud-provider-placement-api"));
    }

    @Test
    void mappingRequiresAuthoritativeSourceMethodAndTimestamp() {
        assertThrows(IllegalArgumentException.class, () -> new FailureDomainMapping(
                Map.of(), "source", "method", T0));
        assertThrows(IllegalArgumentException.class, () -> new FailureDomainMapping(
                Map.of("rack-a", "zone-1"), " ", "method", T0));
        assertThrows(IllegalArgumentException.class, () -> new FailureDomainMapping(
                Map.of("rack-a", "zone-1"), "source", "", T0));
        assertThrows(NullPointerException.class, () -> new FailureDomainMapping(
                Map.of("rack-a", "zone-1"), "source", "method", null));
    }

    @Test
    void missingRackEvidenceDoesNotProduceVerifiedPlacementEvenWithMapping() {
        FailureDomainMapping mapping = FailureDomainMapping.verified(
                Map.of("rack-a", "zone-1"), "source", "method", T0);
        FailureDomainAssessment assessment = FailureDomainAssessment.assess(snapshot(Map.of()), mapping);
        assertEquals(FailureDomainAssessment.Status.UNVERIFIED_LABEL_ONLY, assessment.status());
    }
}
