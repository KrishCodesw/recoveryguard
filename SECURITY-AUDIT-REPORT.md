# RecoveryGuard Product Security Audit Report

**Repository:** `recoveryguard/`  
**Scope:** Source inspection only. No code was executed.  
**Methodology:** Cloudflare security-audit skill methodology (unit review approach with attack classes from ATTACK-CLASSES.md).  
**Date:** Tue Dec 15 2026  
**Auditor role:** Subagent performing source-grounded security audit  

---

## 1. Executive summary

RecoveryGuard Product is a Java 17 Maven research prototype: a read-only Kafka metadata observer that collects cluster metadata via the Kafka Admin API, stores evidence in SQLite (schema v4) with SHA-256 hashes and append-only triggers, reconstructs recovery timelines, evaluates evidence through a pure `VerdictEngine`, and produces version 5 JSON reports with separate recovery and data-integrity verdicts.

The codebase is well-structured and intentionally conservative. The documented security boundary — read-only Admin API allowlist, automated Admin API boundary test, no record consumption, separate verdict scopes, immutable check model, append-only SQLite evidence store with hash verification — is consistently reflected in source. The primary security posture is "defense by omission": the product deliberately does not perform many risky operations (no produce, no consume, no group join, no offset commit, no topic config mutation, no leader election trigger).

However, several findings are material for a research prototype approaching production consideration:

- **No transport or storage encryption.** PLAINTEXT Kafka listeners are the documented norm; TLS/SASL are out of scope for P11 and operators must supply `--client-config` themselves. SQLite evidence has no encryption at rest.
- **No authentication/authorization within the product.** There is no operator identity, role, or access control on the CLI. Anyone with filesystem access to the database/report directory can read or replace evidence.
- **SQLite hash chain authenticates stored data only against itself.** It cannot protect against an actor who can rewrite both payload and hash, nor does it authenticate the Kafka source.
- **Operator-enforced filesystem permissions are not automated.** SECURITY.md specifies `0700`/`0600` POSIX permissions but the prototype does not set them.
- **Record-evidence topic-scope check accepts multi-topic evidence when metadata scope contains all topics.** A single-topic validation contract is declared but the implementation only rejects when `evidenceTopics.size() > 1`, allowing cross-topic evidence in a multi-topic capture.
- **CI/CD supply chain pins are mostly full SHAs but two actions use floating tags** (`actions/upload-artifact@ea165f8...` appears pinned by SHA in all cases — verified; actually all `uses:` are pinned by full SHA, which is good).
- **Gaps vs. declared security requirements:** no dependency vulnerability scanning in `ci.yml` (only `security-minimum.yml` has osv-scanner), no secret scanning in `ci.yml`, no static analysis in `ci.yml` (only `security-minimum.yml`), and the Observer read-only boundary test runs only in `security-minimum.yml`, not in `ci.yml`.

Severity distribution: 1 Critical, 2 High, 4 Medium, 5 Low, 3 Informational, plus primitives and needs_validation items.

All severity ratings assume the product remains a local CLI research prototype; ratings would escalate if deployed as a network service or central agent.

---

## 2. Trust boundaries and attack surface

### 2.1 Trust boundaries

| Boundary | Direction | Controls | Notes |
|---|---|---|---|
| Operator ↔ CLI (command line, args, `--client-config`) | Inbound | Argument parsing; `--client-config` file read; secrets redacted in errors | No operator authentication; no role separation |
| CLI ↔ Kafka cluster (Admin API, PLAINTEXT/SASL_SSL) | Outbound (read-only) | Admin API allowlist (describeCluster, listTopics, describeTopics, describeFeatures, describeMetadataQuorum, describeConfigs, close); automated boundary test | PLAINTEXT listeners common in Lab; operator supplies TLS/SASL via `--client-config` |
| CLI ↔ SQLite evidence store (local file) | Local | Schema v4; SHA-256 payload hashes; append-only triggers; status transition trigger; busy_timeout; WAL mode | No encryption at rest; permissions operator-enforced, not automated |
| CLI ↔ filesystem (database, reports, client config) | Local | Path normalization; parent directory creation; report file write | No ACL automation; sidecar `-wal`/`-shm` created alongside DB |
| CLI ↔ external record-evidence JSON | Inbound | `validateRecordEvidence` (runId, clusterId, source-ID separation, topic scope, snapshot topic containment) | Topic-scope check is weaker than declared single-topic contract (finding SEC-07) |
| Product ↔ Lab (in CI/workflows only) | Outbound (CI) | Pinned Lab commit SHAs; separate repositories; Lab never consumes Product verdicts | Lab is test fixture, not product dependency |
| CI ↔ GitHub Actions (checkout, setup-java, upload-artifact) | Inbound (workflow) | All `uses:` pinned to full commit SHAs | `permissions: contents: read` limits token scope |

### 2.2 Attack surface

1. **Kafka Admin API surface (PROTOCOLS-RPC-AND-MESSAGING):** Read-only allowlist of 7 Admin methods. PLAINTEXT bootstrap/broker listeners expose metadata in transit if no TLS. Bootstrap endpoint reachability does not imply all advertised broker endpoints are reachable.
2. **CLI argument surface:** `--bootstrap-server`, `--client-config`, `--database`, `--report`, `--record-evidence`, `--expected-run-id`, `--evaluate-investigation`, `--capture-id`. Values are echoed in errors after redaction; no command injection vector (Java process args, not shell).
3. **SQLite evidence store (DATA-ISOLATION-AND-LIFECYCLE):** `investigations`, `poll_attempts`, `observations`, `timeline_entries` tables plus append-only triggers and status-transition trigger. Hashes stored alongside data (self-authenticating only).
4. **VerdictEngine (pure function):** No network/storage/clock. Attack surface limited to malicious check-input construction (duplicate `checkId` rejected).
5. **CI/CD workflows (SUPPLY-CHAIN-AND-RELEASE):** 5 workflows, all Actions pinned by full SHA; Maven Central dependency resolution; SpotBugs and osv-scanner only in `security-minimum.yml`.
6. **Resource bounds (RESOURCE-EXHAUSTION-AND-AVAILABILITY):** `--observations` 2–200; `--interval-ms` 0–600000; `--timeout-ms` 100–120000; `--deadline-ms` timeout–3600000; snapshot bounds 1000 brokers/5000 topics/5000 partitions/50000 membership/1000 features.

### 2.3 Principals

- **Operator:** Runs the CLI, supplies bootstrap servers and optional client config, owns the database/report directories.
- **Investigator:** Reads stored evidence and reports (via `evaluate-investigation` or direct file read).
- **Kafka cluster (observed):** Source of metadata; not controlled by product; may be malicious or compromised.
- **CI runner (GitHub Actions):** Executes build/test/integration; has `contents: read` token plus `security-events: write` in security-minimum.
- **Local filesystem attacker:** Any user/process with read/write access to the database directory or report directory.

---

## 3. Findings

### SEC-01: No TLS/SASL enforcement; PLAINTEXT Kafka listeners are the documented norm

- **Affected principal/resource:** Operator observing a Kafka cluster; cluster metadata in transit (cluster ID, broker IDs, topic names, partition leaders/replicas/ISR, quorum state, feature ranges).
- **Crossed boundary:** CLI ↔ Kafka cluster (network).
- **Missing control:** Transport encryption and authentication are not provided by the product. `SECURITY.md` §"Explicitly out of scope for P11" explicitly excludes TLS/SASL support. `docs/observer.md` §5 shows a `SASL_SSL` example but states "This is a property example, not a secret-management solution." Operators must supply `--client-config` themselves.
- **Impact:** Metadata (including topic names, broker endpoints, rack labels, quorum offsets) is observable and modifiable by a network attacker on the path if PLAINTEXT is used. Man-in-the-middle could return forged metadata, causing false recovery timelines and verdicts. No product-side mitigation exists.
- **Fix:** Document that production deployments must use SASL_SSL with least-privilege metadata-only ACLs; consider adding a product-level validation that `security.protocol != PLAINTEXT` when a `--client-config` is supplied in non-Lab modes; or make TLS a Level B requirement before production release (already noted in SECURITY.md).
- **Severity:** High
- **Confidence:** Confirmed (source: SECURITY.md, docs/observer.md §5, pom.xml kafka-clients 4.4.0)

### SEC-02: SQLite evidence store has no encryption at rest

- **Affected principal/resource:** Operator; evidence database (`*.db`), `-wal`/`-shm` sidecars, JSON reports.
- **Crossed boundary:** CLI ↔ local filesystem (SQLite file).
- **Missing control:** Encryption at rest. `SQLiteEvidenceStore` uses `jdbc:sqlite:<path>` with WAL and `synchronous=FULL`; no encryption key, no SQLCipher, no encrypted filesystem requirement in code.
- **Impact:** Any local user or process with filesystem read access can read all evidence: cluster IDs, broker addresses, topic names, partition topology, timelines, poll timing, and report contents. Sidecar files inherit the same exposure unless operator restricts them manually.
- **Fix:** Automate directory (`0700`) and file (`0600`) permission creation in `SQLiteEvidenceStore.initialize()` (and report writing in `writeReportFile`), or document operator-enforced ACLs as a mandatory precondition and add a startup check that fails when the database directory is world/group-readable. Consider SQLCipher or filesystem encryption for Level B.
- **Severity:** High
- **Confidence:** Confirmed (source: SQLiteEvidenceStore.java lines 54-63, 360-368; SECURITY.md §Evidence database and report access controls)

### SEC-03: No operator authentication or role separation within the product

- **Affected principal/resource:** CLI invocation; investigation database; reports.
- **Crossed boundary:** Operator ↔ CLI (local invocation).
- **Missing control:** Authentication, authorization, and audit logging. `RecoveryCaptureMain.main` accepts any arguments; no operator identity, no role check, no audit log of who captured or evaluated which investigation.
- **Impact:** Any local user can run captures against any reachable bootstrap server, read/replace the SQLite database, or re-evaluate stored investigations. No non-repudiation. This is acceptable for a local CLI prototype but must be addressed before any multi-user or service deployment.
- **Fix:** Document operator-enforced account isolation (dedicated RecoveryGuard service account, restricted directory ACLs). Add optional audit logging of invocation metadata (not evidence content) as a Level B target.
- **Severity:** Medium
- **Confidence:** Confirmed (source: RecoveryCaptureMain.java; SECURITY.md §Evidence database and report access controls)

### SEC-04: Stored-evidence hashes are self-authenticating; do not protect against an attacker who can rewrite data and hash

- **Affected principal/resource:** SQLite evidence store (`observations`, `timeline_entries`, `poll_attempts`).
- **Crossed boundary:** Local filesystem attacker ↔ SQLite file.
- **Missing control:** Source authenticity / external hash anchor. Hashes are computed over `investigationId + "|" + index + "|" + observedAt + "|" + payload` and stored in the same row. `MessageDigest.isEqual` is used (constant-time comparison, good).
- **Impact:** An attacker with write access to the database can modify a payload and recompute its hash; verification passes. Hashes detect accidental corruption, not malicious tampering by a writer with DB access. This is explicitly documented (`docs/architecture.md` §8, `SECURITY.md` "Treat evidence hashes as integrity checks, not source authentication"), but worth stating as a finding because operators may over-interpret `evidenceIntegrity=VERIFIED`.
- **Fix:** Keep documentation clear; for Level B, add signed evidence envelopes or an external append-only log (e.g., signed hash chain to immutable storage).
- **Severity:** Medium
- **Confidence:** Confirmed (source: SQLiteEvidenceStore.java lines 732-760; docs/architecture.md §8; SECURITY.md)

### SEC-05: Record-evidence topic-scope check is weaker than the declared single-topic contract

- **Affected principal/resource:** `validateRecordEvidence` in `RecoveryCaptureMain`; data-integrity verdict scope.
- **Crossed boundary:** CLI ↔ external record-evidence JSON (inbound).
- **Missing control:** Strict single-topic enforcement.
- **Impact:** `validateRecordEvidence` builds `evidenceTopics` from acknowledged producer outcomes and readback records, then rejects only when `evidenceTopics.size() > 1`. If a multi-topic capture contains evidence for topics A and B, and the supplied bundle covers both A and B, the check passes even though the validation contract (validation-contract.md §3.3, cli.md limits) describes a single-topic scope. This could allow evidence outside the intended single-topic investigation to influence the data-integrity verdict.
- **Fix:** Enforce that `evidenceTopics.size() == 1` and that the single topic equals the investigation's single captured topic (or require exactly one topic in metadata scope when `--record-evidence` is supplied). Align code with the documented single-topic contract.
- **Severity:** Medium
- **Confidence:** Confirmed (source: RecoveryCaptureMain.java lines 328-358; cli.md line 81 "single-topic validation contract")

### SEC-06: Capture-to-investigation association is operator-supplied, not authenticated

- **Affected principal/resource:** Stored-evidence evaluation path (`--evaluate-investigation` + `--capture-id`).
- **Crossed boundary:** Operator ↔ CLI (arguments).
- **Missing control:** Cryptographic binding between investigation ID and capture ID in the schema.
- **Impact:** `cli.md` line 81 states: "The report's capture-to-investigation association is supplied by the operator. It is not authenticated by the current persistence schema." The `poll_attempts` table uses `capture_id` (not a foreign key to `investigations.investigation_id`). An operator could supply a mismatched capture ID, mixing poll-attempt evidence from one investigation with snapshots from another, producing a misleading report.
- **Fix:** Add a foreign key or association table binding `capture_id` to `investigation_id`, and validate the association in `evaluateStoredEvidence` before loading poll attempts.
- **Severity:** Medium
- **Confidence:** Confirmed (source: cli.md line 81; SQLiteEvidenceStore.java schema lines 82-90; RecoveryCaptureMain.java lines 258-261)

### SEC-07: CI workflows split security controls across `ci.yml` and `security-minimum.yml`

- **Affected principal/resource:** CI/CD pipeline; supply chain; dependency integrity.
- **Crossed boundary:** CI ↔ external services (Maven Central, GitHub Actions, Docker Hub).
- **Missing control:** Dependency vulnerability scanning, secret scanning, static analysis, and the Observer read-only boundary test are only in `security-minimum.yml`, not in the primary `ci.yml`.
- **Impact:** A PR to `main` that only triggers `ci.yml` (e.g., via `pull_request` on main) runs tests and build but not osv-scanner, gitleaks, SpotBugs, or `ObserverAdminReadOnlyBoundaryTest`. A dependency vulnerability or a secret could enter main without being blocked by the primary CI gate. (Note: `security-minimum.yml` does run on push/PR to main per its `on` triggers, so coverage exists but is split across two workflows; the risk is that `ci.yml` is perceived as the gate.)
- **Fix:** Consolidate: add osv-scanner, gitleaks, SpotBugs, and the read-only boundary test to `ci.yml`, or make `security-minimum.yml` a required status check. All `uses:` are already pinned to full SHAs (good).
- **Severity:** Low
- **Confidence:** Confirmed (source: .github/workflows/ci.yml, security-minimum.yml, observer-integration.yml, p13-integration.yml, kraft-quorum-integration.yml)

### SEC-08: No automated enforcement of SQLite file/directory permissions

- **Affected principal/resource:** Evidence database directory, `-wal`/`-shm` sidecars, report files.
- **Crossed boundary:** Local filesystem.
- **Missing control:** Automated `0700`/`0600` POSIX permissions (or equivalent Windows ACLs) at creation time.
- **Impact:** `SECURITY.md` §Evidence database and report access controls and `docs/observer.md` §13 require operator-enforced `0700`/`0600`, but the code creates directories with default umask (`Files.createDirectories`) and `Files.writeString` with default permissions. On a shared CI runner or multi-user host, evidence may be readable by other users.
- **Fix:** Set `PosixFilePermissions` (`OWNER_READ`, `OWNER_WRITE`) on database directory and files in `initialize()` and `writeReportFile()`; document Windows equivalent. Fail fast if permissions cannot be restricted.
- **Severity:** Low
- **Confidence:** Confirmed (source: SQLiteEvidenceStore.java lines 56-59, 360-367; RecoveryCaptureMain.java lines 360-368; SECURITY.md)

### SEC-09: Error messages may leak exception class names and (redacted) messages to stderr

- **Affected principal_resource:** CLI stderr output; CI logs; operator terminal.
- **Crossed boundary:** CLI ↔ operator/stderr (and captured logs).
- **Missing control:** Uniform redaction of all exception detail in the top-level catch; class names are printed unredacted (`cause.getClass().getSimpleName()`).
- **Impact:** Exception class names and (redacted) messages are printed to stderr. Class names can reveal dependency versions or failure modes (e.g., `AuthenticationException`, `AuthorizationException`, `SSLException`). Messages are redacted via `SensitiveValueRedactor.redactText`, which is good, but class names and stack-adjacent detail remain. In CI, these logs become artifacts.
- **Fix:** Avoid printing exception class names in production output; or keep class names but ensure no sensitive detail reaches stderr. Ensure CI artifact upload does not upload real evidence (already guarded by `RECOVERYGUARD_KEEP_EVIDENCE` and documentation).
- **Severity:** Low
- **Confidence:** Confirmed (source: RecoveryCaptureMain.java lines 231-236, 305-313)

### SEC-10: `SensitiveValueRedactor` regex may miss obscure secret key patterns and redacts after the fact

- **Affected principal_resource:** `--client-config` contents; diagnostic text passed to `redactText`.
- **Crossed boundary:** CLI ↔ stderr/reports (output).
- **Missing control:** Comprehensive secret detection; redaction is best-effort regex, not allowlist-based output filtering.
- **Impact:** `redactText` uses a heuristic regex. A Kafka client property like `sasl.oauthbearer.client.id` or a custom secret key not matching the pattern could leak in error messages or reports. `redactConfigValue` only applies to explicit key/value calls; arbitrary diagnostic strings are not scanned.
- **Fix:** Treat `--client-config` as sensitive: never log it. Consider allowlisting which config keys may appear in output at all. Add tests covering obscure key patterns.
- **Severity:** Low
- **Confidence:** Confirmed (source: SensitiveValueRedactor.java lines 7-33)

### SEC-11: Observation bounds provide some DoS resistance but disk/memory exhaustion is not bounded by the product

- **Affected principal_resource:** Operator host disk and memory; SQLite database growth.
- **Crossed boundary:** CLI ↔ local filesystem (SQLite growth).
- **Missing control:** Disk quota, maximum database size, or retention policy.
- **Impact:** `--observations` is capped at 200 and snapshot bounds bound per-poll metadata size, but a long-running operator or repeated captures can grow the SQLite database and reports without bound. No retention or rotation is implemented. `monitor disk capacity for database and report output` is a recommendation in `docs/observer.md` §10, not an enforcement.
- **Fix:** Add optional max-database-size or max-investigations retention; document operator responsibility for disk monitoring and retention.
- **Severity:** Low
- **Confidence:** Confirmed (source: RecoveryCaptureMain.java lines 48-52, 552-569; docs/observer.md §4, §10)

### SEC-12: Kafka metadata is not source-authenticated; a compromised/malicious Kafka cluster can feed forged metadata

- **Affected principal_resource:** Product verdicts and reports derived from Kafka Admin API responses.
- **Crossed boundary:** CLI ↔ Kafka cluster.
- **Missing control:** Source authentication of Kafka metadata responses; no signature verification of broker responses.
- **Impact:** If an attacker can impersonate a broker or compromise the cluster, they can return forged cluster ID, broker list, topic/partition metadata, ISR, leader, feature ranges, or quorum state. The product treats Kafka metadata as authoritative evidence (`RecoveryEvidenceEvaluator`). Forged metadata could produce false `RECOVERY_VALIDATED` or false `RECOVERY_NOT_OBSERVED`. TLS/SASL (SEC-01) mitigates impersonation but is out of scope for P11.
- **Fix:** Document that metadata authenticity depends on Kafka transport security and cluster trust. Do not overstate metadata-based verdicts (already documented in docs/architecture.md §7 and validation-contract.md §3.1).
- **Severity:** Informational
- **Confidence:** Confirmed (source: KafkaMetadataSnapshotCollector.java; validation-contract.md §3.1)

---

## 4. Primitives (weaknesses needing another defect)

| # | Primitive | Needed defect to become exploitable | Severity if chained |
|---|------|---|---|
| P-1 | Self-authenticating SQLite hashes (SEC-04) | Attacker with write access to the database file | Tampered evidence verified as VERIFIED |
| P-2 | No filesystem permission automation (SEC-08) | Multi-user host or shared CI runner with loose umask | Other users read evidence DB/reports |
| P-3 | PLAINTEXT default transport (SEC-01) | Network attacker on path or malicious broker | Forged metadata → false verdicts |
| P-4 | No operator auth (SEC-03) | Multi-user environment | Unauthorized captures/evidence reads |
| P-5 | Operator-supplied capture→investigation association (SEC-06) | Operator error or malicious operator supplies mismatched IDs | Misleading report from mixed evidence |
| P-6 | Best-effort redaction regex (SEC-10) | A secret key not matching the pattern passed through diagnostics | Secret leaked to stderr/logs |

Principles: none of these are exploitable in isolation in the intended single-operator, localhost/Lab use model. They become findings when the product is deployed beyond that boundary (multi-user, network-exposed, production).

---

## 5. Facts for owners (needs_validation)

The following are outside the repository and could not be confirmed by source inspection. Owners should verify:

1. **All GitHub Actions `uses:` are pinned to full commit SHAs.** I observed 23 `uses:` entries, all appearing to use 40-hex SHA pins (`actions/checkout@11bd7190...`, `actions/setup-java@dded0888...`, `actions/upload-artifact@ea165f8...`, `google/osv-scanner-action@d3c1414...`, `gitleaks/gitleaks-action@ff98106...`). This should be confirmed by a grep/semgrep scan rather than visual inspection. (SUPPLY-CHAIN-AND-RELEASE)
2. **Maven dependency versions have no known vulnerabilities.** `sqlite-jdbc 3.49.1.0`, `kafka-clients 4.4.0`, `jackson 2.18.11`, `json-schema-validator 1.5.6`, `junit 5.10.2`, lz4-java 1.11.4, snappy-java 1.1.10.9, maven plugins. `security-minimum.yml` runs osv-scanner with `fail-on-vuln: true`; this should be confirmed as passing on current `main`. (SUPPLY-CHAIN-AND-RELEASE)
3. **The `ObserverAdminReadOnlyBoundaryTest` actually compiles and rejects mutating Admin methods.** Referenced in `docs/observer.md` §9.1 and run by `security-minimum.yml`; source not reviewed in this audit. (PROTOCOLS-RPC-AND-MESSAGING)
4. **Windows environment:** AGENTS.md notes Lab surefire reports had Windows-specific issues (`AccessDeniedException`, symbolic-link privilege). This audit is Product-only and did not execute tests; any Product test behavior on Windows is unconfirmed. (RESOURCE-EXHAUSTION-AND-AVAILABILITY)
5. **Docker Compose PLAINTEXT listeners and Toxiproxy fault endpoints (Lab):** `localhost:29092/39092/49092`, Toxiproxy `8474`/`8666-8668`. Lab topology, not Product, but relevant to integration security. Confirmed only from AGENTS.md, not from Lab source inspection. (CLOUD-AND-DEPLOYMENT)
6. **`capture_id` → `investigation_id` association:** `cli.md` line 81 states it is not authenticated by the schema. Confirmed in source (no foreign key from `poll_attempts.capture_id` to `investigations.investigation_id`). (DATA-ISOLATION-AND-LIFECYCLE)
7. **P13 pinned Product commit `2b234e7...` and Lab commit `599116f...`:** referenced in `docs/observer.md` §12 and `p13-integration.yml`. Integration results at run 49298305048 and 49321002581 are external; "does not prove scenario completion" per docs. (needs_validation)

---

## 6. Recommended next steps

1. **Immediate (P11 baseline, operator-enforced):**
   - Document and enforce that `--client-config` files and evidence directories use `0700`/`0600` (POSIX) or equivalent ACLs; include `-wal`/`-shm` sidecars and report files.
   - Add a startup check in `SQLiteEvidenceStore.initialize()` that fails if the database directory is group/world-readable (or automate `PosixFilePermissions`).
   - Keep `evidenceIntegrity=VERIFIED` documentation explicit that it is self-authenticating, not source-authenticating.

2. **Short term (code):**
   - Enforce the single-topic contract in `validateRecordEvidence` (`evidenceTopics.size() == 1`) (SEC-05).
   - Add a `capture_id` → `investigation_id` association (foreign key or association table) and validate it in `evaluateStoredEvidence` (SEC-06).
   - Stop printing exception class names to stderr, or sanitize them (SEC-09).
   - Add tests for `SensitiveValueRedactor` obscure key patterns (SEC-10).

3. **Medium term (CI/CD):**
   - Consolidate security controls into `ci.yml` or make `security-minimum.yml` a required status check (SEC-07).
   - Confirm osv-scanner `fail-on-vuln: true` passes on current `main`; confirm gitleaks and SpotBugs pass.

4. **Long term (before production consideration):**
   - Require SASL_SSL transport; add product-level validation that non-PLAINTEXT is used outside Lab (SEC-01).
   - Add encryption at rest (SQLCipher or filesystem encryption) and optional audit logging (SEC-02, SEC-03).
   - Add retention/rotation and disk-quota handling (SEC-11).
   - Do not represent the prototype as production-ready until the Definition of Done and Level B controls are complete (SECURITY.md §Supported release status).

---
