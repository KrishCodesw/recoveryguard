# RecoveryGuard — Definition of Done

**Status:** Authoritative completion checklist  
**Scope:** RecoveryGuard Product and RecoveryGuard Lab  
**Review date:** 2026-12-14  
**Product repository:** `KrishCodesw/recoveryguard`  
**Lab repository:** `KrishCodesw/recoveryguard-lab`

This document is the single completion checklist for the two repositories. It replaces informal claims that RecoveryGuard is complete.

A checked item requires code, tests, documentation, and retained evidence where applicable. A design note or passing unit test alone does not prove operational completion.

## 1. Completion levels

Do not mix research completion with production readiness.

### Level A — Research prototype complete

- [x] All ten RG-00 through RG-09 scenarios have an approved design. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docs/stage-3.6-scenario-specification.md).
- [x] All scenarios that can run in the available test environment have repeatable Lab implementations. RG-04 and RG-05 runners and workflows exist; their acceptance repetitions remain open. See the [Lab RG-04 workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/.github/workflows/rg04-controller-quorum-loss.yml) and [Lab RG-05 workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/.github/workflows/rg05-elr-recovery.yml).
- [x] Scenarios that need external infrastructure have real infrastructure tests or are clearly recorded as blocked. See [RG-03, RG-07, and RG-09 blockers](https://github.com/KrishCodesw/recoveryguard/blob/05760dfdc1fca1d305073fe0de7718cb6107f09a/docs/final-report.md#overall-limitations). RG-04 and RG-05 remain separate open Level A acceptance gates.
- [ ] Product observation and verdict evaluation work for the evidence sources that the product claims to support.
- [x] Product and Lab remain independent. See [Product architecture](https://github.com/KrishCodesw/recoveryguard/blob/05760dfdc1fca1d305073fe0de7718cb6107f09a/docs/architecture.md) and [P13 pinned integration workflow](https://github.com/KrishCodesw/recoveryguard/blob/05760dfdc1fca1d305073fe0de7718cb6107f09a/.github/workflows/p13-integration.yml).
- [ ] Required repetitions pass and their evidence bundles are retained.
- [x] The final report states what was tested, what passed, and what remains unproven. See [Final Experiment Report](final-report.md).

### Level B — Production release ready

Level A is required first. Level B also requires the production controls in Sections 8–12. Do not claim production readiness until all required controls have test evidence and an approved operating model.

## 2. Repository and architecture boundaries

### Product

- [ ] Product runs independently of the Lab.
- [ ] Product has no compile-time, runtime, image, or build dependency on Lab code.
- [ ] Observer uses Kafka Admin APIs only.
- [ ] Observer does not consume records, join consumer groups, commit offsets, produce records, alter topic or broker configuration, change assignments, or trigger recovery.
- [ ] Product collection, persistence, check evaluation, and verdict selection remain separate responsibilities.
- [ ] Verdict evaluation is deterministic for the same inputs.
- [ ] Missing, partial, stale, conflicting, and unordered evidence remains visible.
- [ ] The product does not infer causality or state transitions that it did not observe.
- [ ] Product claims are limited to the declared validation scope.

### Lab

- [ ] Lab owns workload generation, failure injection, the independent acknowledgement ledger, readback, and ground-truth verification.
- [ ] Lab does not use Product verdicts as its ground truth.
- [ ] Each run uses a unique run ID and a new topic.
- [ ] Each run has a manifest with topology, Kafka version, configuration, workload, fault, timing, and software revisions.
- [ ] Failure cleanup restores stopped services and records incomplete failures.
- [ ] Run output, broker data, credentials, and generated evidence are not committed to source control.

## 3. Evidence and verdict contract

- [ ] Every check declares its evidence requirements, scope, outcome meaning, and limitations.
- [ ] Every check result has a stable check ID and exact evidence references.
- [ ] Evidence references point to the exact observation, timeline entry, or external evidence item.
- [ ] Metadata recovery and record integrity remain separate verdict scopes.
- [ ] `RECOVERY_VALIDATED` never implies that acknowledged records were preserved.
- [ ] `DATA_INTEGRITY_VALIDATED` requires complete independent expected-write and readback evidence.
- [ ] `DATA_INTEGRITY_FAILURE` requires a proven violation of the declared integrity invariant.
- [ ] Unknown producer outcomes remain unknown. They are not converted into acknowledgements or rejections.
- [ ] Missing records with unknown producer outcomes remain inconclusive.
- [ ] Missing records with complete acknowledged-write evidence can prove an integrity failure.
- [ ] Incomplete capture, stale evidence, conflicting sources, and execution errors produce the correct non-positive result.
- [ ] Verdict precedence is documented and covered by tests.
- [ ] Evidence hashes are described as stored-evidence integrity checks, not source authentication.
- [ ] Evidence schema and report version are explicit.
- [ ] Evidence bundles identify their source, scope, run, cluster, and producer/readback completeness.
- [ ] Product can reject malformed, incomplete, mismatched, or unsupported evidence bundles.
- [ ] Product does not silently accept evidence from a different run, topic, cluster, or scope.

## 4. Scenario acceptance — all ten scenarios

The scenario set contains **ten scenarios: RG-00 through RG-09**.

For each scenario:
- [ ] Approved objective and failure model.
- [ ] Explicit topology and preconditions.
- [ ] Unique run manifest and deterministic setup.
- [ ] Fault injection with a bounded timeout and safe cleanup.
- [ ] Independent ground-truth evidence.
- [ ] Product evidence collection and evaluation, where the scenario requires it.
- [ ] Expected pass, failure, and inconclusive outcomes.
- [ ] Preserved logs, reports, and evidence bundle.
- [ ] No weakened assertion or simulated result presented as a real infrastructure result.

| Scenario | Required Lab proof | Additional acceptance |
|---|---|---|
| RG-00 — Abrupt leader failure | Kill the active partition leader; observe replacement leader and full ISR recovery; verify all confirmed writes | Three clean repetitions; include pre-fault, during-fault, and post-recovery state |
| RG-01 — Sustained load and follower catch-up | Stop a non-leader follower while confirmed writes continue; restart it; measure ISR restoration and record integrity | Three clean repetitions; measured host baseline, throughput, latency percentiles, resource use, replication lag, and recovery time; Product integration must pass |
| RG-02 — Throttled reassignment plus second broker failure | Start reassignment with a declared throttle; inject a second broker failure during reassignment; observe progress, ISR, and final placement | Advanced profile with at least six brokers; prove whether reassignment progresses or stalls; verify confirmed writes and final replica placement |
| RG-03 — Log-directory failure and storage replacement | Fail a broker log directory; observe offline log directory and replica movement/recovery; replace or restore storage | Separate data storage from OS/container storage; include real disk or volume failure; Strimzi/PVC extension is a separate acceptance target |
| RG-04 — KRaft controller quorum loss | Isolate or stop controllers while brokers remain healthy; observe quorum loss and recovery | Dedicated topology with at least three controllers and at least three brokers; controller-only failure must not be represented by a combined broker/controller failure |
| RG-05 — ELR-aware recovery | Exercise eligible leader recovery using actual Eligible Leader Replica state and independently verified records | Kafka 4.4.0 capability preflight; collect actual ELR state; do not substitute generic unclean election for ELR evidence |
| RG-06 — Producer acknowledgement uncertainty | Delay or interrupt the producer response after broker-side acceptance; preserve producer outcome and independent readback | At least five isolated timing-sensitive repetitions; test acknowledged, unknown, rejected, present, missing, and mismatched cases; Product must return the correct separate verdicts |
| RG-07 — Rack or availability-zone loss | Remove a declared rack or availability zone and observe placement and recovery | Real separate failure domains for an AZ claim; a local rack label simulation must be reported only as a simulation |
| RG-08 — Observation gaps | Create short-lived transitions between polls and controlled observer outages; compare actual fault timeline with observed timeline | Report poll interval, blind window, collection failures, stale evidence, and uncertainty; never invent unseen transitions |
| RG-09 — Transaction coordinator recovery | Interrupt transaction coordinator or transaction-state availability during transactions; recover and inspect committed visibility | Transactional producer and `read_committed` verifier; distinguish committed, aborted, pending, and unknown transaction outcomes |

### Repetition policy

- [ ] Deterministic scenarios have at least three clean successful repetitions.
- [ ] Timing-sensitive scenarios have at least five clean successful repetitions after a dry run.
- [ ] Repetitions use unique topics and run IDs.
- [ ] A failed or contaminated run is retained and labelled. It is not counted as a successful repetition.
- [ ] A run is not accepted only because the script exited with code zero. Its evidence must satisfy the scenario assertions.
- [ ] Repetition counts apply to each declared topology/configuration where the result is claimed.

## 5. Product Observer requirements

### Current metadata path

- [ ] Collect cluster ID, broker IDs, controller identity, topics, partitions, leaders, replicas, ISR, and relevant topic configuration.
- [ ] Record request start/end times, observation timestamps, request errors, and per-source completeness.
- [ ] Detect broker membership, leader, and ISR changes.
- [ ] Preserve deterministic timeline ordering and mark ambiguous ordering.
- [ ] Keep snapshots immutable.
- [ ] Persist investigations and observations outside the monitored Kafka cluster.
- [ ] Verify stored evidence and report verification limits.
- [ ] Handle process interruption without treating an interrupted investigation as complete.
- [ ] Bound poll count, interval, request timeout, retries, and output size.
- [ ] Continue to report partial collection instead of hiding failed Admin API calls.

### Advanced evidence sources

Implement only when the Kafka API and target version provide a reliable source. Record unsupported capabilities as unavailable, not as empty or healthy.

- [ ] Replica reassignment state and progress.
- [ ] Replica lag or catch-up progress.
- [ ] Offline log directories and log-directory replica state.
- [x] Collect partition ELR and last-known ELR candidate IDs, plus broker-supported and cluster-finalized feature levels through Kafka `DescribeFeatures`.
- [ ] Validate ELR-aware leader recovery and candidate eligibility in a controlled RG-05 experiment.
- [x] KRaft quorum status, leader, voters, and metadata high-watermark/lag evidence. Product integration passed on the P13 merge commit in [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306).
- [x] Capture broker rack labels returned by Kafka metadata.
- [ ] Map rack labels to verified independent failure domains for an availability-zone claim.
- [ ] Observation gaps, stale intervals, and source-level collection failures outside the tested RG-08 path.
- [ ] Transaction coordinator and transaction-state evidence required by RG-09.

### Runtime behaviour

- [ ] Handle Kafka broker restart and temporary endpoint loss.
- [ ] Reconnect after transient network failure with bounded backoff.
- [ ] Apply per-request and overall investigation deadlines.
- [ ] Handle authorization failure without endless retries.
- [ ] Handle malformed or partial Admin API responses safely.
- [ ] Shut down cleanly and close Admin clients and database connections.
- [ ] Avoid unbounded memory growth during long captures.
- [ ] Prevent concurrent runs from corrupting or mixing evidence.
- [ ] Report observer health separately from Kafka health.

## 6. Lab and experiment engineering

- [ ] Provide isolated Compose profiles for scenarios that fit on one host.
- [ ] Provide separate profiles or documented infrastructure for six-broker reassignment, dedicated controllers, and separate storage.
- [ ] Keep the default local profile safe for development and clearly label its limits.
- [ ] Use non-compacted topics and sufficient retention for the experiment window.
- [ ] Confirm initial replica assignment and ISR before every fault.
- [ ] Verify the intended target is the component being failed.
- [ ] Record fault start and end from an independent source.
- [ ] Make cleanup safe when the runner is interrupted.
- [ ] Preserve producer logs, ledger, verifier report, evidence bundle, topology description, and broker logs.
- [ ] Make artifact upload fail when required evidence is missing.
- [ ] Provide a way to inspect and download every evidence artifact.
- [ ] Keep experiment runs isolated from parallel runs.

## 7. Security requirements

### Research prototype minimum

- [ ] No secrets in source, committed files, logs, reports, or CI output.
- [ ] Local plaintext listeners bind only to local or isolated test networks.
- [ ] The Lab is never used with production data.
- [ ] Sensitive Kafka configuration values are redacted.
- [ ] Evidence files and databases have documented access controls.
- [ ] Dependencies are checked for known vulnerabilities.

### Production release gate

- [ ] TLS and supported SASL modes are tested against a real secured Kafka profile.
- [ ] Least-privilege Kafka ACLs are documented and tested for every Admin API operation.
- [ ] Secret injection and rotation are documented and tested.
- [ ] Evidence at rest is protected using an approved encryption model.
- [ ] Evidence export and deletion controls are implemented.
- [ ] Access to investigations and reports is authenticated and authorized.
- [ ] Audit events cover access, export, deletion, and configuration changes.
- [ ] Threat model covers malicious evidence, compromised credentials, tampered storage, and denial-of-service inputs.
- [ ] Vulnerability reporting and dependency update policy are defined.

## 8. Performance and scale

- [ ] Measure Observer CPU, memory, network, and Kafka Admin API request load.
- [ ] Measure the impact of polling interval and partition count.
- [ ] Test large topic and partition counts.
- [ ] Test large broker counts and metadata responses.
- [ ] Test long investigations and database growth.
- [ ] Test concurrent investigations and define supported concurrency.
- [ ] Define practical limits for capture duration, observations, partitions, and evidence size.
- [ ] Measure Lab workload throughput, producer latency percentiles, broker resource use, replication lag, and recovery time.
- [ ] Define a repeatable benchmark host and workload profile.
- [ ] Publish measured limits. Do not claim scale or high throughput without results.

## 9. Persistence and evidence lifecycle

- [ ] Version the database schema and report schema.
- [ ] Define migration and rollback behaviour.
- [ ] Define database locking and concurrent-writer behaviour.
- [ ] Define retention, cleanup, and disk-full behaviour.
- [ ] Define export format and integrity verification after export.
- [ ] Define backup and restore procedures.
- [ ] Test recovery from interrupted writes and corrupted evidence.
- [ ] Keep evidence outside the Kafka cluster under investigation.
- [ ] State that hashes alone do not provide source authenticity or tamper-proof storage.

## 10. API, CLI, and user-facing output

- [ ] Publish a stable CLI configuration reference.
- [ ] Define exit codes for pass, failure, inconclusive, invalid input, and execution error.
- [ ] Publish a versioned machine-readable report schema.
- [ ] Validate reports against a schema in tests.
- [ ] Include investigation ID, cluster ID, time range, product version, Kafka version, scope, checks, evidence references, limitations, and verdicts.
- [ ] Provide clear distinction between recovery status and data-integrity status.
- [ ] Provide human-readable summary and machine-readable output.
- [ ] Ensure output never claims more than the evidence proves.
- [ ] Define backward compatibility and schema migration policy.

## 11. Build, CI, and supply chain

- [ ] Product build and unit tests pass on the supported JDK.
- [ ] Lab ground-truth build and tests pass.
- [ ] Shell scripts pass syntax checks and lint checks.
- [ ] Compose profiles pass health checks.
- [ ] Product/Lab integration tests pass against a pinned Lab commit.
- [ ] All required scenario workflows pass.
- [ ] CI preserves required evidence even when a scenario fails.
- [ ] CI fails if required evidence is absent or incomplete.
- [ ] CI tests the read-only Observer boundary.
- [ ] CI tests malformed, stale, partial, and mismatched evidence.
- [ ] CI runs dependency and static security checks.
- [ ] Workflow actions and external dependencies are pinned or controlled.
- [ ] Workflow timeouts and concurrency rules prevent stale or conflicting runs.
- [x] The compatibility matrix names the exact Product test head and Lab commit used. See [compatibility matrix](../docs/compatibility.md) and [P13 integration run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).

## 12. Packaging, deployment, and operations

### Research prototype

- [ ] Build a runnable Product JAR.
- [ ] Build a runnable Lab ground-truth JAR.
- [ ] Document prerequisites and exact commands.
- [ ] Document the supported local topology and its limits.
- [ ] Provide example configuration with no real secrets.
- [ ] Provide sample reports and evidence bundles.

### Production release gate

- [ ] Define the supported deployment model. The current product is a local Java CLI, not a distributed Agent platform.
- [ ] Provide a container image only after the runtime and security model are defined.
- [ ] Define installation, upgrade, rollback, and uninstall procedures.
- [ ] Define health checks, logs, metrics, and alerting.
- [ ] Define backup, restore, retention, and incident response.
- [ ] Define supported Kafka distributions, broker versions, authentication modes, and topologies.
- [ ] Publish a version, changelog, license, SBOM, and release artifacts.
- [ ] Publish known limitations and support policy.

## 13. Documentation and project governance

- [x] Product architecture matches the code. See [Product architecture](../docs/architecture.md) and the Product implementation at [main commit 05760df](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a).
- [ ] Lab architecture matches the actual Compose and external profiles.
- [ ] Scenario specification matches the current scripts and workflows.
- [ ] Validation contract, decision table, code, and tests agree.
- [x] Compatibility claims have integration evidence for the exact tested cases. Untested cases remain excluded. See [compatibility matrix](../docs/compatibility.md).
- [x] Current implementation is separate from target architecture. See [Product architecture, Section 11](../docs/architecture.md#11-target-architecture--not-implemented).
- [ ] Every incomplete requirement is marked OPEN or BLOCKED with a reason and owner.
- [ ] No document describes a simulation as a real failure-domain test.
- [x] No document calls the project production-ready before Level B passes. See [README](../README.md), [architecture](../docs/architecture.md), and [final report](final-report.md).
- [ ] Contribution guidance matches the active project-owner workflow.

**Change-control rule:** All changes must use a short-lived branch and a pull request. Direct commits to `main` are not permitted.

## 14. Current audit baseline — 2026-12-14

This section records the current Product main revision, the Lab commit pinned by P13, and the latest verified workflows. A cancelled or in-progress workflow is not a pass.

Current source revisions:
- Product main: [05760dfdc1fca1d305073fe0de7718cb6107f09a](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a), merged P13 PR [#35](https://github.com/KrishCodesw/recoveryguard/pull/35).
- Product source tested by P13: [2b234e724a4caadcf9fbf9970f5b5fd10c317717](https://github.com/KrishCodesw/recoveryguard/commit/2b234e724a4caadcf9fbf9970f5b5fd10c317717).
- Pinned Lab: [599116fe715903177d48cbbea8a6e62d34bf9e09](https://github.com/KrishCodesw/recoveryguard-lab/commit/599116fe715903177d48cbbea8a6e62d34bf9e09).

### Product repository

- [x] Product and Lab are separate repositories.
- [x] Product collects broker rack labels, partition ELR/last-known ELR candidates, broker-supported/finalized feature metadata, and KRaft quorum metadata through Kafka Admin APIs.
- [x] Product persists extended metadata and poll evidence in SQLite schema v4 and emits CLI report schema v5.
- [x] Product Maven CI passed on the P13 merge commit in [run 49321002149](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Product KRaft quorum integration passed on the P13 merge commit in [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306).
- [x] Product Security minimum workflow passed on the P13 merge commit in [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).
- [x] P13 RG-02 three-run Product/Lab evidence comparison passed in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). The run retained its RG-02 evidence artifact.
- [ ] P13 RG-00, RG-01, RG-06, and RG-08 Product integration job has not completed acceptance at this review. See [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). Its job status must be checked before it is called a pass.
- [ ] Post-merge Observer integration on Product main is not yet validated. [Run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581) is the retry after the first attempt received HTTP 429 from Maven Central. The retry was in progress at this review.
- [x] Historical Product/Lab integrations passed five RG-06 evaluations in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and five RG-08 comparisons in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604).
- [ ] A stable public service API is not defined. The version 5 JSON report is a CLI contract, not a public API.
- [ ] RG-04 and RG-05 do not have accepted three-run Lab evidence. Implementation and a preflight do not count as accepted scenario runs.
- [ ] Detailed compatibility is limited to the exact Kafka 4.4.0, JDK 17, and Docker Compose profiles in [docs/compatibility.md](../docs/compatibility.md).
- [ ] Level B security, deployment, support, and operating controls remain open.

### Lab repository

- [x] RG-00 passed three isolated 10,000-record repetitions; 30,000/30,000 confirmed writes were preserved ([run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)).
- [x] RG-01 passed three isolated 10,000-record repetitions; 30,000/30,000 confirmed writes were preserved ([run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)).
- [x] RG-02 passed three isolated 32,000-record repetitions; 96,000/96,000 confirmed writes were preserved ([run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)).
- [x] RG-06 passed five isolated acknowledgement-uncertainty repetitions ([run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)).
- [x] RG-08 passed five isolated observation-gap repetitions ([run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838)).
- [ ] RG-03 is BLOCKED: separate broker data and KRaft metadata storage and a controlled volume failure are not available.
- [ ] RG-04 has a dedicated-controller runner and three-run workflow, but no accepted three-run result is recorded. See [workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/.github/workflows/rg04-controller-quorum-loss.yml).
- [ ] RG-05 ELR preflight passed. The first recovery run [48965581657](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48965581657) failed. The corrected three-run recovery sequence is implemented but not accepted.
- [ ] RG-07 is BLOCKED: separate physical or cloud failure domains are not available.
- [ ] RG-09 is BLOCKED: transactional workload, coordinator failure procedure, and independent `read_committed` verifier are not available.

### Level A disposition

Level A is **not signed off**. The top-level requirements for current Product integration and all required repetitions remain open. RG-04 and RG-05 are executable in the current Lab profile and therefore remain Level A acceptance gates. They must not be moved to Level B or described as external-infrastructure exclusions.

The [Final Experiment Report](../docs/final-report.md) gives the objective, topology, repetitions, result, evidence, claim limits, and built-versus-target architecture for each scenario.

## 15. Final acceptance campaign

Run this campaign only after the implementation work is complete.

1. Freeze the Product and Lab commit SHAs.
2. Record the toolchain, Kafka version, topology, and configuration.
3. Run all unit, integration, shell, and security checks.
4. Run all ten scenarios with the required repetition counts.
5. Inspect every evidence bundle and compare it with the independent ledger.
6. Confirm that Product verdicts match the declared evidence semantics.
7. Confirm the Observer read-only boundary.
8. Run performance and scale tests against declared limits.
9. Verify documentation, report schemas, packaging, and release metadata.
10. Publish a completion report with pass, fail, inconclusive, and blocked results.

A scenario is complete only when its evidence is accepted. A workflow being green is necessary but not sufficient.

## 16. Definition of complete

RecoveryGuard Level A is complete only when every applicable Level A item is checked and every external-infrastructure blocker has either been tested on real infrastructure or is explicitly excluded from the claimed scope.

RecoveryGuard Level B is complete only when all production release gates are checked.

Never replace an untested requirement with a placeholder, mock, simulation, or weaker assertion and then mark it complete.
