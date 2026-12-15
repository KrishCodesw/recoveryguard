# THREAT-MODEL.md — RecoveryGuard Product

**Repository:** `recoveryguard/`  
**Method:** Cloudflare security-audit skill threat-model format  
**Date:** Tue Dec 15 2026  
**Status:** Source-grounded threat model for the read-only Kafka metadata observer (Java 17, SQLite schema v4, report v5).  
**Scope:** Product only. RecoveryGuard Lab is a separate repository and is not part of this threat model.

---

## 1. Who can attack (adversary model)

| Adversary | Capabilities | Motivation |
|---|---|---|
| **A1 — Network attacker on path** | Can observe, inject, drop, or modify TCP traffic between the CLI and the Kafka bootstrap/broker endpoints. Can spoof broker responses if the cluster uses PLAINTEXT or unauthenticated listeners. | Cause the Observer to collect forged metadata, producing false timelines and false recovery verdicts. |
| **A2 — Compromised or malicious Kafka cluster** | Controls one or more brokers or the KRaft controller. Returns arbitrary (but protocol-valid) Admin API responses for describeCluster, listTopics, describeTopics, describeFeatures, describeMetadataQuorum, describeConfigs. | Forge cluster identity, broker set, topic/partition topology, leaders, ISR, feature ranges, or quorum state to influence verdicts. |
| **A3 — Local filesystem attacker** | Any user or process on the operator host with read/write access to the SQLite database directory, `-wal`/`-shm` sidecars, report files, or `--client-config` file. | Read sensitive operational metadata (cluster IDs, broker endpoints, topic names, timelines); tamper with stored evidence; replay or substitute investigations. |
| **A4 — Local operator (insider / mistake)** | Runs the CLI; supplies `--bootstrap-server`, `--client-config`, `--database`, `--report`, `--record-evidence`, `--expected-run-id`, `--evaluate-investigation`, `--capture-id`. | Intentionally or accidentally supplies mismatched capture/investigation IDs, points the tool at an attacker-controlled cluster, or substitutes a fabricated record-evidence bundle. |
| **A5 — CI supply-chain attacker** | Can modify GitHub Actions workflow files, dependency versions (pom.xml), or the Maven Central artifacts resolved during build. | Inject malicious code into the build, steal secrets from CI, or introduce a vulnerable dependency. |

Out of scope: attackers who can execute arbitrary code on the operator host outside the CLI (that subverts the entire trust model); attackers who compromise the operator's secret store (secrets are operator-mantained, not product-managed); attackers who break Kafka itself at the protocol level beyond Admin API response forgery.

---

## 2. Security properties that must hold

| # | Property | Rationale |
|---|----------|-----------|
| P-1 | **Read-only observation.** The Observer never creates a Consumer, joins a group, commits offsets, produces, creates/deletes topics, alters configuration, changes assignments, or triggers leader election. | Prevents the tool from becoming a write vector into Kafka. Enforced by the Admin API allowlist and `ObserverAdminReadOnlyBoundaryTest`. |
| P-2 | **Metadata recovery and data integrity are separate scopes.** A `RECOVERY_VALIDATED` verdict never implies record integrity; `DATA_INTEGRITY_VALIDATED` requires independent record-level evidence. | Prevents over-claiming. Core to the product's value proposition. |
| P-3 | **Stored evidence is append-only and hash-verified.** `poll_attempts`, `observations`, `timeline_entries` have update/delete triggers; payloads carry SHA-256 hashes verified on read/complete. | Detects accidental or unauthorized modification of stored evidence by a non-writer. |
| P-4 | **Verdicts are a pure function of immutable `CheckResult` inputs.** `VerdictEngine` has no Kafka, storage, clock, network, or mutable global dependencies. | Deterministic, auditable decisions; no side-channel through the engine. |
| P-5 | **Sensitive values are redacted before output.** SASL JAAS, passwords, secrets, tokens, keystore/truststore/private-key values are redacted in `SensitiveValueRedactor` and in CLI error paths. | Prevents credential leakage to stderr, reports, and CI logs. |
| P-6 | **Unknown producer outcomes remain `INCONCLUSIVE`; they are never converted to acknowledgements or rejections.** | Avoids false data-integrity claims (RG-06 semantics). |
| P-7 | **Evidence hashes verify stored data against stored hashes only; they do not prove source authenticity.** | Honest scoping of the integrity control. |
| P-8 | **Check IDs are unique; optional advisory checks cannot block a positive verdict; proven violations take precedence.** | Deterministic verdict precedence. |
| P-9 | **All GitHub Actions `uses:` are pinned to full commit SHAs.** | Supply-chain integrity for CI. |
| P-10 | **Evidence databases, sidecars, and reports use restrictive filesystem permissions (`0700`/`0600` POSIX or equivalent).** | Confidentiality of operational metadata on the local host. |

Properties P-1 through P-8 are implemented in code. P-9 is implemented in CI (visual confirmation of SHA pins; needs_validation to confirm with an automated scan). P-10 is operator-enforced per SECURITY.md and is NOT automated by the product (a gap, see findings).

---

## 3. Defects the owners want found

The following defects, if present, would violate the properties above and should be treated as blocking findings:

1. **Any non-allowlisted Kafka `Admin` method called on a variable typed as `Admin`.** Violates P-1. Detected by `ObserverAdminReadOnlyBoundaryTest`; a negative regression case confirms `deleteTopics` is rejected.
2. **`VerdictEngine` reading Kafka, storage, clock, filesystem, network, or using mutable global state.** Violates P-4. (By design it is pure; any such addition is a defect.)
3. **A metadata check returning `VIOLATION_PROVEN` for record loss or acknowledged-write loss.** Violates P-2; validation-contract.md §4.1 explicitly forbids this.
4. **Converting an `UNKNOWN` producer outcome into an acknowledgement or a rejection.** Violates P-6.
5. **Stored-evidence hash verification passing for a tampered payload when the hash was also recomputed.** Expected given self-authenticating hashes (P-3 is only tamper-evident, not tamper-proof against a writer); owners want this limitation documented, not "fixed" by pretending hashes authenticate the source.
6. **A secret (SASL JAAS, password, token, keystore/truststore path/value) appearing unredacted in CLI stderr, reports, or CI logs.** Violates P-5.
7. **A `--record-evidence` bundle covering multiple topics being accepted as a single-topic validation scope.** Violates the declared single-topic contract (finding SEC-05 in the audit report).
8. **`--evaluate-investigation` and `--capture-id` accepting mismatched/unassociated IDs.** Violates the capture→investigation association (finding SEC-06).

---

## 4. Defects the owners explicitly do NOT act on

These are out of scope for this research prototype; owners should not spend effort "fixing" them within the current design:

1. **TLS/SASL transport security.** Explicitly out of scope for P11 (SECURITY.md §"Explicitly out of scope for P11"). Operators supply `--client-config` themselves. Level B target.
2. **Encryption at rest for SQLite.** Not implemented; operator-enforced file permissions only. Level B target.
3. **Operator authentication, authorization, audit logging, role separation.** Not a distributed service or central agent; local CLI only. Level B target.
4. **Source authentication of Kafka metadata responses.** Product treats Admin API responses as the evidence source; authenticity depends on Kafka transport security and cluster trust (A1/A2 mitigated by deployment, not product).
5. **Reading Kafka records to obtain record-integrity evidence.** Explicitly forbidden; record integrity requires a separate independent evidence bundle (validation-contract.md §3.3).
6. **Blocking all network-based DoS.** Bounds exist (`--observations` ≤ 200, snapshot bounds, timeouts, deadline) but disk/memory exhaustion from repeated captures is operator-managed (SEC-11).
7. **Supporting non-Kafka-4.4.0 distributions, other security modes, or other topologies.** Tested integration profile is Kafka 4.4.0 KRaft Docker Compose only (docs/architecture.md §12).

---

## 5. What a finding must show

For a security finding against this product to be valid, it must demonstrate one of the following:

- **Boundary crossed:** Identify the crossed trust boundary (e.g., CLI↔Kafka, CLI↔filesystem, operator↔CI, supply chain).
- **Property violated:** Map to a specific property P-1 through P-10 that is violated.
- **Principal:** Identify the adversary (A1–A5) capable of exercising it.
- **Missing control:** Name the control that is absent or weak (e.g., no TLS enforcement, no filesystem permission automation, no capture→investigation binding).
- **Impact:** Concrete consequence (forged metadata → false verdict; evidence read by another user; secret leaked to stderr; CI supply-chain compromise).
- **Confidence:** Confirmed (grounded in source/CI files reviewed) vs. needs_validation (fact outside the repo, e.g., dependency vulnerability status, Windows test behavior, automated SHA-pin scan result).
- **Fix:** Specific, actionable remediation consistent with the prototype's read-only, local-CLI design and the P11 / Level B split in SECURITY.md.

Findings must not claim that `RECOVERY_VALIDATED` proves record preservation, that evidence hashes authenticate the Kafka source, or that the product is production-ready — those are explicitly disclaimed claims, not defects.

---
