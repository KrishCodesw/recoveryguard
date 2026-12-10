# RecoveryGuard — Definition of Done

**Status:** Authoritative completion checklist  
**Scope:** RecoveryGuard Product and RecoveryGuard Lab  
**Review date:** 2026-12-07  
**Product repository:** `KrishCodesw/recoveryguard`  
**Lab repository:** `KrishCodesw/recoveryguard-lab`

This document is the single completion checklist for the two repositories. It replaces informal claims that RecoveryGuard is complete.

A checked item requires code, tests, documentation, and retained evidence where applicable. A design note or passing unit test alone does not prove operational completion.

## 1. Completion levels

Do not mix research completion with production readiness.

### Level A — Research prototype complete

- [ ] All ten RG-00 through RG-09 scenarios have an approved design.
- [ ] All scenarios that can run in the available test environment have repeatable Lab implementations.
- [ ] Scenarios that need external infrastructure have real infrastructure tests or are clearly recorded as blocked.
- [ ] Product observation and verdict evaluation work for the evidence sources that the product claims to support.
- [ ] Product and Lab remain independent.
- [ ] Required repetitions pass and their evidence bundles are retained.
- [ ] The final report states what was tested, what passed, and what remains unproven.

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
- [ ] KRaft quorum status, leader, voters, and metadata high-watermark/lag evidence.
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
- [ ] The compatibility matrix names the exact product and Lab commits used.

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

- [ ] Product architecture matches the code.
- [ ] Lab architecture matches the actual Compose and external profiles.
- [ ] Scenario specification matches the current scripts and workflows.
- [ ] Validation contract, decision table, code, and tests agree.
- [ ] Compatibility claims have integration evidence.
- [ ] Current implementation is separate from target architecture.
- [ ] Every incomplete requirement is marked OPEN or BLOCKED with a reason and owner.
- [ ] No document describes a simulation as a real failure-domain test.
- [ ] No document calls the project production-ready before Level B passes.
- [ ] Contribution guidance matches the active project-owner workflow.

**Change-control rule:** All changes must use a short-lived branch and a pull request. Direct commits to `main` are not permitted.

## 14. Current audit baseline — 2026-12-10

This section records retained evidence on the current `main` branches. It is not a claim that the project is complete. A cancelled or failed workflow is not a pass.

Current main refs: Product `560495d8b5c543244641f219509e0d9c79e16d99` (2026-12-10 08:01:56 UTC); Lab `d93d77fe42ded8db0b0b20f27633638645fb38f8` (2026-12-10 08:02:13 UTC). Merged since 2026-12-06: Product PRs [#25](https://github.com/KrishCodesw/recoveryguard/pull/25), [#27](https://github.com/KrishCodesw/recoveryguard/pull/27), [#28](https://github.com/KrishCodesw/recoveryguard/pull/28), [#29](https://github.com/KrishCodesw/recoveryguard/pull/29), and documentation sync [#30](https://github.com/KrishCodesw/recoveryguard/pull/30); Lab PRs [#12](https://github.com/KrishCodesw/recoveryguard-lab/pull/12), [#13](https://github.com/KrishCodesw/recoveryguard-lab/pull/13), [#15](https://github.com/KrishCodesw/recoveryguard-lab/pull/15), and documentation sync [#16](https://github.com/KrishCodesw/recoveryguard-lab/pull/16).

### Product repository

- [x] Product and Lab are separate repositories.
- [x] Product uses Kafka Admin APIs for cluster, broker, topic, partition, leader, replica, and ISR metadata.
- [x] Product collects broker rack labels and partition ELR/last-known ELR candidate IDs.
- [x] Product collects Kafka supported feature ranges, finalized feature ranges, source broker ID, and finalized feature epoch through `DescribeFeatures`.
- [x] Product persists the extended snapshot data in SQLite evidence schema version 4. Older snapshots without these fields are read as unavailable, not as ELR-disabled.
- [x] Product has bounded capture, timeline reconstruction, SQLite persistence, stored-evidence hash checks, and a deterministic internal VerdictEngine.
- [x] P3 implementation and documentation are merged in PR [#27](https://github.com/KrishCodesw/recoveryguard/pull/27). Maven CI passed 120 tests on main in [run 48369296784](https://github.com/KrishCodesw/recoveryguard/actions/runs/48369296784).
- [x] P4 implementation and documentation are merged in PR [#28](https://github.com/KrishCodesw/recoveryguard/pull/28). Maven CI passed 138 tests on main in [run 48406690015](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406690015).
- [x] P5 implementation and documentation are merged in PR [#29](https://github.com/KrishCodesw/recoveryguard/pull/29). Maven CI passed 154 tests on main in [run 48487406846](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406846).
- [x] Product Maven CI passed 154 tests on the P5 implementation commit `096d60da582570c811d1ec328c469830861fa557` in [run 48487406846](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406846). The current documentation-only main commit `560495d8b5c543244641f219509e0d9c79e16d99` also passed Maven CI in [run 48500825820](https://github.com/KrishCodesw/recoveryguard/actions/runs/48500825820).
- [ ] Product Observer integration on current `main` is not yet validated. The latest run [48500825782](https://github.com/KrishCodesw/recoveryguard/actions/runs/48500825782) is in progress at this review. The prior main run [48487406795](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406795) was cancelled. P3 run [48369296411](https://github.com/KrishCodesw/recoveryguard/actions/runs/48369296411) and P4 run [48406689949](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406689949) were also cancelled. The P3 and P5 PR-head Observer runs [48007882022](https://github.com/KrishCodesw/recoveryguard/actions/runs/48007882022) and [48486356688](https://github.com/KrishCodesw/recoveryguard/actions/runs/48486356688) failed. Do not treat these runs as passes.
- [x] Product integration passed for five RG-06 evaluations and five RG-08 comparisons in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604).
- [ ] Detailed ELR and rack snapshot values are not exposed as a stable public report/API contract. Extended evidence is persisted in SQLite.
- [ ] A public API contract is not defined. P5 delivers the CLI report contract and schema v5; this does not define a public API.
- [ ] RG-05 ELR-aware leader recovery is not validated. Metadata collection alone does not prove election behaviour.
- [ ] Product/Lab comparison for RG-02 has not run.
- [ ] Production security and deployment controls are not complete.

### Lab repository

- [x] Three-broker Kafka 4.4.0 combined KRaft profile exists for RG-00, RG-01, RG-06, and RG-08.
- [x] Independent acknowledgement ledger and record verifier exist.
- [x] RG-00 passed three isolated 10,000-record repetitions: 30,000 confirmed writes preserved ([Lab run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)).
- [x] RG-01 passed three isolated 10,000-record repetitions: 30,000 confirmed writes preserved ([Lab run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)).
- [x] RG-06 passed five isolated Lab repetitions. Each run preserved one confirmed write and found one unknown outcome ([Lab run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)).
- [x] RG-08 passed five isolated Lab repetitions in [run 47522454251](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47522454251). The total workload was 75,000 confirmed writes, all preserved. The Lab monitor observed ISR 3→2→3 inside the sparse observation gap.
- [x] RG-06 Product integration passed all five evaluations in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475).
- [x] RG-08 Product integration passed all five comparisons in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604).
- [x] RG-02 Lab acceptance passed three isolated repetitions in [run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) and three isolated repetitions in [run 47628225997](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997). The declared throttle was 262,144 B/s. The second broker failed during active reassignment. All 96,000/96,000 confirmed writes were preserved. Final target placement and throttle cleanup were verified.
- [ ] Product-side RG-02 comparison has not run.
- [ ] RG-03 requires separate metadata and broker-data storage plus controlled disk/volume failure tests.
- [ ] RG-04 requires a controlled controller-quorum loss and a broker failure during that outage. The dedicated-controller topology exists in the RG-02 profile but RG-04 is not implemented.
- [ ] RG-05 requires an ELR capability preflight, an actual multi-failure ELR recovery sequence, and independent record verification.
- [ ] RG-07 requires independent physical or cloud failure domains. Local rack labels are not an availability-zone test.
- [ ] RG-09 requires transactional workloads, coordinator failure, transaction-state recovery, and `read_committed` verification.
- [ ] RG-01 CI uses a 10,000-record workload. It does not prove the host-specific high-load measurements in the scenario specification.

### Current CI results

- Product Maven CI on current main commit `560495d8b5c543244641f219509e0d9c79e16d99` [48500825820](https://github.com/KrishCodesw/recoveryguard/actions/runs/48500825820): passed.
- Product Observer integration on the same main commit [48500825782](https://github.com/KrishCodesw/recoveryguard/actions/runs/48500825782): in progress at this review; not a pass.
- Lab Kafka smoke test on current main commit `d93d77fe42ded8db0b0b20f27633638645fb38f8` [48500868914](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48500868914): passed.

### Historical CI and scenario evidence

- Product P3 Maven CI [48369296784](https://github.com/KrishCodesw/recoveryguard/actions/runs/48369296784): passed 120 tests. Observer integration [48369296411](https://github.com/KrishCodesw/recoveryguard/actions/runs/48369296411): cancelled.
- Product P4 Maven CI [48406690015](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406690015): passed 138 tests. Observer integration [48406689949](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406689949): cancelled.
- Product PR #25 head `c849079b7c352779f1f237f27e7d824d790301b3`: Maven [47785940777](https://github.com/KrishCodesw/recoveryguard/actions/runs/47785940777) passed; Observer integration [47785940783](https://github.com/KrishCodesw/recoveryguard/actions/runs/47785940783) passed.
- Product PR #27 head `3bbea8d1a71dcfc0f15ec9b49c92da5c5566aa54`: Maven [48007881996](https://github.com/KrishCodesw/recoveryguard/actions/runs/48007881996) passed; Observer integration [48007882022](https://github.com/KrishCodesw/recoveryguard/actions/runs/48007882022) failed.
- Product PR #28 head `d9414c0bb1152c9f865cf787d02deaf618674646`: Maven [48406062245](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406062245) passed; Observer integration [48406062380](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406062380) cancelled.
- Product PR #29 head `8ea44fae040ff85174e42395b2122b4a12bd220a`: Maven [48486356692](https://github.com/KrishCodesw/recoveryguard/actions/runs/48486356692) passed; Observer integration [48486356688](https://github.com/KrishCodesw/recoveryguard/actions/runs/48486356688) failed. Post-merge Maven CI passed in [48487406846](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406846); post-merge Observer integration [48487406795](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406795): cancelled.
- Product integration [47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604): passed the five-run RG-06 and RG-08 Product evaluations.
- Lab RG-02 [47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) and [47628225997](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997): passed three repetitions each.
- Lab main-branch workflow results after governance merge: RG-00 [47994426728](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47994426728), RG-01 [47994426726](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47994426726), RG-02 [47994426697](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47994426697), RG-08 [47994426750](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47994426750), Lab smoke [47994426786](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47994426786), and ground-truth recorder CI [47994426861](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47994426861): all passed.
- Lab PR #15 head `c4347f91138b6397ddce511794e22bc9d8a356b9`: Lab Kafka smoke [47995173179](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47995173179) passed. Lab main PR #15 merge head `3f90aa31f21e4b91e55dff25c60ea0df942e279a`: Lab Kafka smoke [47999128812](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47999128812) passed.
- Lab post-merge smoke [47999128812](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47999128812): passed.
 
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
