# P14 — Level B completion plan

**Status:** In progress  
**Repository:** `KrishCodesw/recoveryguard`  
**Branch:** `p14/level-b-foundation`  
**Tracking PR:** [#43](https://github.com/KrishCodesw/recoveryguard/pull/43)  
**Base:** `main` after P13 PR #42  
**Target:** Complete the Level B engineering and release-readiness requirements in the Definition of Done (DoD).

## 1. Objective and completion rule

P14 is the Level B production-readiness workstream. It must produce a tested product, a defined operating model, and evidence for every applicable Level B requirement.

P14 completion does not mean automatic production approval. Release approval requires:
1. Level A sign-off.
2. All applicable Level B requirements closed with evidence.
3. External-infrastructure blockers either tested in a real environment or formally excluded from the release claim.
4. An approved operating and support model.

A requirement stays OPEN until its acceptance evidence exists. Documentation alone is not implementation evidence where the requirement asks for a test or control.

## 2. Entry conditions and invariants

- P13 PR #42 is merged into Product `main`.
- Use the exact merged Product SHA and pinned Lab SHA for integration work.
- Keep Product independent of Lab at build and runtime.
- Keep the Observer read-only. Use Kafka Admin APIs only.
- Do not read records, join consumer groups, commit offsets, produce records, alter assignments, change broker or topic configuration, or trigger recovery.
- Do not weaken assertions to obtain a pass.
- Do not treat unavailable data as zero, empty success, or proof of absence.
- Keep recovery verdicts separate from data-integrity verdicts.
- Keep Level A closeout items assigned to P15. Do not move them into P14 to improve the completion percentage.

## 3. Requirement map

| Work package | Scope | DoD mapping | Required output |
|---|---|---|---|
| P14.1 Kafka operational metadata | Reassignment, replica lag/catch-up, offline log directories | L130–L132 | Collector, evidence model, evaluator rules, tests, Kafka integration |
| P14.2 Secure Kafka connection | TLS, supported SASL modes, ACLs, secret injection and rotation | L181–L183 | Secured Kafka profile, auth tests, ACL matrix, secret operations guide |
| P14.3 Evidence security and access | Encryption at rest, export/deletion, authentication/authorization, audit, threat model, vulnerability policy | L184–L189 | Security design, controls, tests, audit records, policy |
| P14.4 Persistence lifecycle | Migration/rollback, locking, retention, export, backup/restore, interrupted writes/corruption, schema compatibility | L207–L212, L226 | Lifecycle contract, migration tests, recovery tests, export verification |
| P14.5 Performance and scale | Observer resource use, request load, large metadata, long and concurrent captures, Lab workload benchmarks, published limits | L193–L202 | Repeatable benchmark harness, raw results, limits report |
| P14.6 Deployment and operations | Deployment model, image decision, install/upgrade/rollback/uninstall, health, logs, metrics, alerting, backup, incident response | L258–L262 | Operating model, deployment artifacts if approved, runbooks and tests |
| P14.7 Compatibility and release supply chain | Kafka/auth/topology support, public API decision, versioning, changelog, licence, SBOM, release artifacts, support policy | L263–L265, L304, L306–L307 | Compatibility matrix, API boundary, release process, SBOM and support policy |
| P14.8 External topology and advanced evidence | Verified failure domains, broader observation gaps, transactions, separate topology profiles | L137–L139, L156, L316, L319–L320 | Real infrastructure plan, supported evidence or explicit blocker records |

## 4. Work package details and acceptance

### P14.1 — Kafka operational metadata

**Scope**
- Replica reassignment state and progress.
- Replica lag and catch-up progress.
- Offline log directories and replica state.

**Implementation**
- Inspect Kafka Admin API support in the pinned Kafka client version before selecting APIs.
- Add typed evidence models. Preserve source, sample time, broker identity, collection status, and error detail.
- Distinguish COMPLETE, PARTIAL, FAILED, and UNAVAILABLE. Preserve unsupported capability as a separate explicit state where needed.
- Add deterministic comparison rules. Do not infer a transition from observations with different or unknown scope.
- Persist the new evidence with a versioned schema change only when required.
- Keep the verdict engine unchanged unless a separate design and review approve a semantic change.

**Acceptance**
- Unit tests cover normal values, empty valid values, null/unknown values, unsupported APIs, authorization failure, timeout, partial response, and broker changes.
- Integration tests use a real Kafka profile for each supported Admin API.
- Evidence survives persistence and reload.
- Reports state what the metadata can and cannot prove.
- No Admin API mutation is introduced.

**Exit:** L130–L132 have direct test and CI evidence.

### P14.2 — Secure Kafka connection

**Scope**
- TLS and supported SASL modes.
- Least-privilege ACLs for every Admin API operation.
- Secret injection and rotation.

**Implementation**
- Publish a matrix of Admin API calls, required Kafka permissions, and expected denial behaviour.
- Add a secured Kafka test profile. Use test certificates and test credentials only.
- Load secrets from an approved external injection mechanism. Do not put secrets in command-line arguments, source, test reports, or logs.
- Define rotation behaviour, connection refresh requirements, failure handling, and rollback.
- Test certificate validation, invalid certificate, expired certificate, valid credentials, invalid credentials, missing ACL, and permitted read-only access.
- Verify that denied operations fail safely and do not cause retry loops.

**Acceptance**
- TLS and each claimed SASL mode pass against a real secured Kafka profile.
- Each required Admin API succeeds with its minimum permission and fails when that permission is removed.
- Secret rotation is tested without exposing secret values.
- CI scans source and artifacts for secrets.
- Only tested modes appear in the compatibility matrix.

**Exit:** L181–L183 have direct integration evidence and an approved operating procedure.

### P14.3 — Evidence security and access

**Scope**
- Encryption at rest.
- Evidence export and deletion.
- Authentication and authorization for investigations and reports.
- Audit events.
- Threat model and vulnerability policy.

**Implementation**
- Select and document the encryption boundary, key ownership, key storage, rotation, backup implications, and failure behaviour.
- Define export format, manifest, hash verification, and import rules. Hashes must not be described as source authentication.
- Define deletion semantics for database rows, exported copies, backups, and audit records.
- Define roles and permissions for create, view, export, delete, and configuration actions.
- Record audit events for access, export, deletion, and configuration changes. Do not log secrets or sensitive payloads.
- Extend the threat model to malicious evidence, compromised credentials, tampered storage, and denial-of-service inputs.
- Define vulnerability intake, severity response, dependency update cadence, and disclosure handling.

**Acceptance**
- Encryption and key failure tests pass.
- Unauthorized access and action tests pass.
- Export integrity is checked after transfer.
- Deletion behaviour is tested and documented, including backup retention limits.
- Audit records are tested for completeness and secret redaction.
- Threat mitigations map to tests or accepted residual risks.
- Vulnerability policy has an owner and response targets.

**Exit:** L184–L189 have evidence and approved policies.

### P14.4 — Persistence and evidence lifecycle

**Scope**
- Migration and rollback.
- Database locking and concurrent writers.
- Retention, cleanup, and disk-full behaviour.
- Export integrity.
- Backup and restore.
- Interrupted writes and corrupted evidence.
- Backward compatibility and schema migration policy.

**Implementation**
- Define supported upgrade paths from every released schema version.
- Define whether downgrade is supported. If it is not safe, require backup and restore instead.
- Define transaction boundaries, lock timeout, busy handling, and single-writer or multi-writer guarantees.
- Define retention by age, size, investigation state, and legal hold where applicable.
- Define safe cleanup and disk-full behaviour. Preserve the last valid evidence state.
- Define a portable export format with a manifest and post-export verification.
- Define consistent backup and restore procedures. Test backup while the database is active.
- Test process termination during writes, truncated files, invalid rows, hash mismatch, and restore from backup.

**Acceptance**
- Migration tests cover supported source versions and failed migration rollback.
- Concurrency tests prove the declared writer model.
- Retention and disk-full tests preserve database consistency.
- Export and restore reproduce the expected evidence and verify hashes.
- Corrupt evidence is rejected or marked invalid. It is never silently repaired into a positive verdict.
- The schema compatibility policy matches actual tests.

**Exit:** L207–L212 and L226 have direct test evidence.

### P14.5 — Performance and scale

**Scope**
- Observer CPU, memory, network, and Admin API request load.
- Poll interval and partition-count impact.
- Large topic/partition and broker counts.
- Long investigations and database growth.
- Concurrent investigations.
- Lab throughput, latency, broker resources, replication lag, and recovery time.
- Repeatable benchmark host and workload.
- Published practical limits.

**Implementation**
- Define a benchmark host profile, OS, CPU, memory, storage, Docker version, Kafka version, JDK, and software revisions.
- Define workloads and dataset sizes. Include small, medium, and stress profiles.
- Measure baseline and repeated runs. Record raw measurements and tool versions.
- Measure observer overhead separately from Kafka workload performance.
- Measure Admin API request count, payload size, timeout rate, and collection duration.
- Measure database growth per observation and per partition.
- Test concurrency at increasing levels. Define the supported concurrency limit from evidence.
- Record p50, p95, and p99 latency where applicable. Do not publish only averages.
- Publish limits with test conditions and confidence limits. Do not extrapolate beyond measured ranges.

**Acceptance**
- Benchmark runs are reproducible from documented commands.
- Raw data and summaries are retained as CI artifacts.
- Repeated results are within a documented variance range or investigated.
- Limits include capture duration, observation count, partition count, broker count, evidence size, and concurrency.
- Performance claims identify exact hardware and topology.

**Exit:** L193–L202 have benchmark evidence and published limits.

### P14.6 — Deployment and operations

**Scope**
- Supported deployment model.
- Container image decision.
- Install, upgrade, rollback, and uninstall.
- Health checks, logs, metrics, and alerting.
- Backup, restore, retention, and incident response.

**Implementation**
- Define the first supported operating model. The current product is a local Java CLI; do not describe it as a distributed agent or service.
- Decide whether a container image is needed. Build one only after runtime, user, filesystem, network, secret, and security boundaries are approved.
- Define installation prerequisites, configuration, upgrade, rollback, and removal.
- Define readiness and liveness only if a long-running service exists. For the CLI, define process exit and capture health semantics.
- Define structured logs and metrics for collection latency, source status, poll gaps, storage errors, and verdict outcomes.
- Define alert thresholds and response actions. Do not alert on a positive recovery verdict as a substitute for operational monitoring.
- Define backup schedule, restore test, retention, and incident response runbooks.

**Acceptance**
- A clean environment can follow the installation guide.
- Upgrade and rollback are tested for every supported package format.
- Health and telemetry fields are documented and tested.
- Runbooks include failure detection, evidence preservation, recovery, escalation, and post-incident review.
- No unsupported deployment mode is claimed.

**Exit:** L258–L262 have tested procedures.

### P14.7 — Compatibility and release supply chain

**Scope**
- Supported Kafka distributions, versions, auth modes, and topologies.
- Public API boundary.
- Versioning and compatibility policy.
- Version, changelog, licence, SBOM, and release artifacts.
- Known limitations and support policy.

**Implementation**
- Define a support matrix with tested, compatible-but-untested, unsupported, and blocked states.
- Keep the CLI JSON report contract separate from any public service API. Decide whether a public API is in scope. Do not claim one exists without a versioned contract and tests.
- Define semantic versioning or another explicit version policy.
- Generate an SBOM for release artifacts. Verify dependency and licence policy.
- Define artifact provenance, checksums, signing, and release retention.
- Publish release notes, known limitations, supported configurations, and support policy.

**Acceptance**
- Every claimed Kafka and authentication combination has a matching test result.
- Report and database compatibility policy is explicit.
- Release artifacts are reproducible or their build provenance is recorded.
- SBOM, checksums, licence, changelog, and version are attached to each release.
- Support policy names supported versions, response expectations, and end-of-support rules.

**Exit:** L263–L265, L304, L306, and applicable L307 requirements have evidence.

### P14.8 — External topology and advanced evidence

**Scope**
- Verified rack-to-failure-domain mapping.
- Observation gaps and source-level failures outside RG-08.
- Transaction coordinator and transaction-state evidence.
- Separate profiles for six-broker reassignment, dedicated controllers, and separate storage.
- External blockers for RG-03, RG-07, and RG-09.

**Implementation**
- Define an authoritative source for rack and failure-domain mapping. Kafka rack labels alone are not proof of physical independence.
- Extend observation-gap tests to source failures, stale intervals, partial responses, and transitions outside the current RG-08 path.
- Define the transaction evidence contract before implementing collection. Distinguish committed, aborted, pending, and unknown states.
- Use an independent transactional workload and `read_committed` verifier for RG-09.
- Keep separate topology profiles and document resource requirements.
- For RG-03, require separate data and metadata storage plus a controlled volume failure.
- For RG-07, require real independent physical or cloud failure domains.
- If required infrastructure is not available, retain BLOCKED status. Do not substitute simulation for real infrastructure evidence.

**Acceptance**
- Failure-domain claims use independently verified infrastructure metadata.
- Transaction evidence is independently verified and does not infer record integrity from metadata.
- Each profile has topology checks, health checks, safe cleanup, and retained artifacts.
- External blockers have owner, required infrastructure, acceptance test, and evidence plan.

**Exit:** L137–L139 and L156 have supported evidence or explicit, reviewed blocker dispositions. L316, L319, and L320 remain BLOCKED until real infrastructure exists.

## 5. Delivery sequence

Use one branch and one PR for each implementation package. Keep PRs small enough to review and test.

| Order | PR scope | Dependency |
|---|---|---|
| 0 | PR #43: P14 plan and contract correction | P13 merged |
| 1 | P14.1: Kafka operational metadata | None beyond P13 |
| 2 | P14.4: Persistence lifecycle foundation | P14.1 evidence model |
| 3 | P14.2: Secure Kafka connection | P14.1 API inventory |
| 4 | P14.3: Evidence security and access | P14.4 storage contract |
| 5 | P14.5: Performance and scale | Stable P14.1 and P14.4 implementation |
| 6 | P14.6: Deployment and operations | P14.2–P14.5 design decisions |
| 7 | P14.7: Compatibility and release supply chain | Supported test matrix and packaging |
| 8 | P14.8: External topology and advanced evidence | Infrastructure availability and approved contracts |

A dependency may be developed in parallel only when its interface and acceptance contract are stable. Do not combine unrelated work into one PR.

## 6. Required evidence for every PR

Each PR must include:
- DoD IDs addressed.
- Problem statement and design choice.
- Files and interfaces changed.
- Threat, compatibility, and migration impact.
- Unit and integration test list.
- Exact commands used.
- CI run links on the exact PR head SHA.
- Evidence artifacts and their retention location.
- Known limitations and untested cases.
- Explicit statement that no unrelated DoD item was closed.

CI acceptance requires all required jobs to complete successfully on the latest PR head. Cancelled, skipped, stale, or missing jobs are not passes. A green unit-test job does not replace a required real Kafka integration test.

## 7. Release gates

### Gate A — Level A prerequisite
P15 must close the remaining Level A requirements. P14 cannot waive this gate.

### Gate B — Level B implementation
All applicable Level B DoD items in Sections 7–12 and the status register must have implementation or approved procedure, tests, and retained evidence.

### Gate C — Security and operations
TLS/SASL, ACLs, secret handling, encryption, access control, audit, vulnerability handling, deployment, backup, restore, and incident response must pass their declared acceptance tests.

### Gate D — Performance and compatibility
Published limits must be measured. Every supported Kafka, JDK, authentication, and topology combination must have a defined evidence status.

### Gate E — Release approval
Review residual risks, blocked scenarios, support policy, and operating ownership. A release must not be called production-ready while a mandatory release gate remains open.

## 8. Out of scope and non-claims

- P14 does not complete Level A scenario acceptance.
- P14 does not prove physical availability-zone independence using local labels or Docker networks.
- Kafka metadata does not prove acknowledged-write durability or application correctness.
- The Observer does not read Kafka records.
- A successful Lab run does not prove production behaviour.
- A documented procedure does not count as a passed test where the DoD requires a test.
- The current approved deployment model is the local Java CLI. A container image is explicitly excluded from the current release claim because the runtime, user, filesystem, network, and secret boundaries are not approved; if a container deployment model is proposed, a container image is required once those boundaries are approved (DoD L259). The exclusion is recorded in the B2 deployment decision record.
- A public service API does not exist unless separately designed, versioned, secured, and tested.

## 9. P14 completion checklist

- [ ] P14.1 — L130–L132 closed with tests and CI evidence.
- [ ] P14.2 — L181–L183 closed with secured Kafka integration evidence.
- [ ] P14.3 — L184–L189 closed with security tests and approved policies.
- [ ] P14.4 — L207–L212 and L226 closed with lifecycle and compatibility tests.
- [ ] P14.5 — L193–L202 closed with repeatable benchmark evidence.
- [ ] P14.6 — L258–L262 closed with tested operating procedures.
- [ ] P14.7 — L263–L265, L304, L306, and applicable L307 closed.
- [ ] P14.8 — L137–L139 and L156 supported or formally blocked; L316, L319, and L320 remain explicit until external tests run.
- [ ] All required PRs reviewed and merged by the repository owner.
- [ ] No required CI job is cancelled, skipped, stale, or missing.
- [ ] Residual risks and release recommendation are recorded.

**P14 is complete only when every applicable item above has evidence. A blocked external requirement remains visible and cannot be counted as passed.**
