# RecoveryGuard — Definition of Done

**Status:** Authoritative completion checklist  
**Scope:** RecoveryGuard Product and RecoveryGuard Lab  
**Review date:** 2026-12-16  
**Product repository:** `KrishCodesw/recoveryguard`  
**Lab repository:** `KrishCodesw/recoveryguard-lab`

This document is the single completion checklist for the two repositories. It replaces informal claims that RecoveryGuard is complete.

A checked item requires code, tests, documentation, and retained evidence where applicable. A design note or passing unit test alone does not prove operational completion.

## 1. Completion levels

Do not mix research completion with production release requirements.

### Level A — Research prototype complete

- [x] All ten RG-00 through RG-09 scenarios have an approved design. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md).
- [x] All scenarios that can run in the available test environment have repeatable Lab implementations. RG-04 and RG-05 have accepted three-run Lab results. See their retained workflows and evidence in Section 14. The [Lab RG-04 workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/.github/workflows/rg04-controller-quorum-loss.yml) and [Lab RG-05 workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/.github/workflows/rg05-elr-recovery.yml).
- [x] Scenarios that need external infrastructure have real infrastructure tests or are clearly recorded as blocked. See [RG-03, RG-07, and RG-09 blockers](final-report.md#overall-limitations). RG-04 and RG-05 are accepted within their declared Lab scopes. Product integration remains a separate open requirement.
- [ ] Product observation and verdict evaluation work for the evidence sources that the product claims to support.
- [x] Product and Lab remain independent. See [Product architecture](https://github.com/KrishCodesw/recoveryguard/blob/05760dfdc1fca1d305073fe0de7718cb6107f09a/docs/architecture.md) and [P13 pinned integration workflow](https://github.com/KrishCodesw/recoveryguard/blob/05760dfdc1fca1d305073fe0de7718cb6107f09a/.github/workflows/p13-integration.yml).
- [x] Required Lab repetitions pass and their evidence bundles are retained for every scenario that can run in the current environment. RG-03, RG-07, and RG-09 remain blocked; Product integration remains open. See Section 14.
- [x] The final report states what was tested, what passed, and what remains unproven. See [Final Experiment Report](final-report.md).

### Level B — Production release gate

Level A is required first. Level B also requires the production controls in Sections 8–12. Do not claim that the product is suitable for production until all required controls have test evidence and an approved operating model.

## 2. Repository and architecture boundaries

### Product

- [x] Product runs independently of the Lab. See [Product architecture](architecture.md), [Product repository](https://github.com/KrishCodesw/recoveryguard), [Lab repository](https://github.com/KrishCodesw/recoveryguard-lab), and [P13 workflow](../.github/workflows/p13-integration.yml).
- [x] Product has no compile-time, runtime, image, or build dependency on Lab code. See [Product pom.xml](../pom.xml), [Product architecture](architecture.md), and [P13 workflow](../.github/workflows/p13-integration.yml), which checks out Lab only as a test fixture.
- [x] Observer uses Kafka Admin APIs only. See [Admin API allowlist](observer.md#91-automated-admin-api-allowlist), [boundary test](../src/test/java/com/recoveryguard/observer/ObserverAdminReadOnlyBoundaryTest.java), and [Security minimum run](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).
- [x] Observer does not consume records, join consumer groups, commit offsets, produce records, alter topic or broker configuration, change assignments, or trigger recovery. See [Observer safety contract](observer.md#9-observer-safety-contract), [boundary test](../src/test/java/com/recoveryguard/observer/ObserverAdminReadOnlyBoundaryTest.java), and [Security minimum run](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).
- [x] Product collection, persistence, check evaluation, and verdict selection remain separate responsibilities. See [architecture](architecture.md#4-current-implementation) and [validation contract](validation-contract.md#2-processing-model).
- [x] Verdict evaluation is deterministic for the same inputs. See [VerdictEngine](../src/main/java/com/recoveryguard/engine/VerdictEngine.java), [decision table](engine-decision-table.md), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Missing, partial, stale, conflicting, and unordered evidence remains visible. See [validation contract](validation-contract.md#4-check-result-contract), [observation-gap tests](../src/test/java/com/recoveryguard/evidence/ObservationGapAnalyzerTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] The product does not infer causality or state transitions that it did not observe. See [architecture observation limits](architecture.md#10-observation-and-causality-limits) and [decision table](engine-decision-table.md#9-recovery-observation-semantics).
- [x] Product claims are limited to the declared validation scope. See [validation contract](validation-contract.md#3-evidence-classes-and-claim-limits) and [final report](final-report.md).

### Lab

- [x] Lab owns workload generation, failure injection, the independent acknowledgement ledger, readback, and ground-truth verification. See [Lab README](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/README.md) and [RG-00 evidence](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490).
- [x] Lab does not use Product verdicts as its ground truth. See [Lab architecture](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docs/architecture.md) and [independent Lab verifier result](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490).
- [x] Each run uses a unique run ID and a new topic. See the [scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md) and retained [RG-02 run](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601).
- [x] Each run has a manifest with topology, Kafka version, configuration, workload, fault, timing, and software revisions. See the [Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md) and retained [RG-02 evidence](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601).
- [x] Failure cleanup restores stopped services and records incomplete failures. See the [RG-02 Lab run](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) and the pinned Lab workflows.
- [x] Run output, broker data, credentials, and generated evidence are not committed to source control. See [Product .gitignore](../.gitignore), [Product instructions](../AGENTS.md), and [Lab instructions](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/AGENTS.md).

## 3. Evidence and verdict contract

- [x] Every check declares its evidence requirements, scope, outcome meaning, and limitations. See [validation contract](validation-contract.md#4-check-result-contract) and [decision table](engine-decision-table.md).
- [x] Every check result has a stable check ID and exact evidence references. See [validation contract](validation-contract.md#4-check-result-contract), [RecoveryEvidenceEvaluator](../src/main/java/com/recoveryguard/engine/RecoveryEvidenceEvaluator.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Evidence references point to the exact observation, timeline entry, or external evidence item. See [validation contract](validation-contract.md#4-check-result-contract), [record evaluator tests](../src/test/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluatorTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Metadata recovery and record integrity remain separate verdict scopes. See [CLI contract](cli.md#output-contract), [decision table](engine-decision-table.md#2-verdict-scopes), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] `RECOVERY_VALIDATED` never implies that acknowledged records were preserved. See [decision table](engine-decision-table.md#2-verdict-scopes) and [validation contract](validation-contract.md#61-validation-scopes).
- [x] `DATA_INTEGRITY_VALIDATED` requires complete independent expected-write and readback evidence. See [record-integrity evaluator](../src/main/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluator.java), [tests](../src/test/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluatorTest.java), and [RG-02 Product comparison](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] `DATA_INTEGRITY_FAILURE` requires a proven violation of the declared integrity invariant. See [record-integrity evaluator](../src/main/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluator.java), [tests](../src/test/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluatorTest.java), and [decision table](engine-decision-table.md#5-data-integrity-decision-behaviour).
- [x] Unknown producer outcomes remain unknown. They are not converted into acknowledgements or rejections. See [RG-06 Lab evidence](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412), [Product evaluations](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475), and [decision table](engine-decision-table.md#8-rg-06-evidence-semantics).
- [x] Missing records with unknown producer outcomes remain inconclusive. See [RG-06 Product integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [decision table](engine-decision-table.md#8-rg-06-evidence-semantics).
- [x] Missing records with complete acknowledged-write evidence can prove an integrity failure. See [record-integrity evaluator tests](../src/test/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluatorTest.java) and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Incomplete capture, stale evidence, conflicting sources, and execution errors produce the correct non-positive result. See [record evidence boundary tests](../src/test/java/com/recoveryguard/observer/RecordEvidenceBoundaryTest.java), [decision table](engine-decision-table.md), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Verdict precedence is documented and covered by tests. See [decision table](engine-decision-table.md#4-recovery-decision-behaviour), [VerdictEngine](../src/main/java/com/recoveryguard/engine/VerdictEngine.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Evidence hashes are described as stored-evidence integrity checks, not source authentication. See [architecture](architecture.md#8-persistence-and-evidence-integrity) and [Observer limits](observer.md#7-report-interpretation).
- [x] Evidence schema and report version are explicit. See [SQLite evidence schema](recovery-evidence.md), [report schema v5](report-v5.schema.json), and [CLI reference](cli.md#output-contract).
- [x] Evidence bundles identify their source, scope, run, cluster, and producer/readback completeness. See [recovery evidence contract](recovery-evidence.md) and [RecordIntegrityEvidenceEvaluator](../src/main/java/com/recoveryguard/engine/RecordIntegrityEvidenceEvaluator.java).
- [x] Product can reject malformed, incomplete, mismatched, or unsupported evidence bundles. See [record evidence boundary tests](../src/test/java/com/recoveryguard/observer/RecordEvidenceBoundaryTest.java) and [P13 Product/Lab integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] Product does not silently accept evidence from a different run, topic, cluster, or scope. See [CLI reference](cli.md), [record evidence boundary tests](../src/test/java/com/recoveryguard/observer/RecordEvidenceBoundaryTest.java), and [P13 Product/Lab integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).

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

- [x] Collect cluster ID, broker IDs, controller identity, topics, partitions, leaders, replicas, ISR, and relevant topic configuration. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Record request start/end times, observation timestamps, request errors, and per-source completeness. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Detect broker membership, leader, and ISR changes. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Preserve deterministic timeline ordering and mark ambiguous ordering. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Keep snapshots immutable. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Persist investigations and observations outside the monitored Kafka cluster. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Verify stored evidence and report verification limits. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Handle process interruption without treating an interrupted investigation as complete. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Bound poll count, interval, request timeout, retries, and output size. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Continue to report partial collection instead of hiding failed Admin API calls. See [Observer operations](observer.md), [recovery evidence model](recovery-evidence.md), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).

### Advanced evidence sources

Implement only when the Kafka API and target version provide a reliable source. Record unsupported capabilities as unavailable, not as empty or healthy.

- [ ] Replica reassignment state and progress.
- [ ] Replica lag or catch-up progress.
- [ ] Offline log directories and log-directory replica state.
- [x] Collect partition ELR and last-known ELR candidate IDs, plus broker-supported and cluster-finalized feature levels through Kafka `DescribeFeatures`.
- [x] Validate ELR-aware leader recovery and candidate eligibility in a controlled RG-05 network-isolation experiment. Three repetitions passed in [Lab run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386).
- [x] KRaft quorum status, leader, voters, and metadata high-watermark/lag evidence. Product integration passed on the P13 merge commit in [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306).
- [x] Capture broker rack labels returned by Kafka metadata.
- [ ] Map rack labels to verified independent failure domains for an availability-zone claim. The failure-domain contract is implemented in [FailureDomainMapping](../src/main/java/com/recoveryguard/evidence/FailureDomainMapping.java) and [FailureDomainAssessment](../src/main/java/com/recoveryguard/evidence/FailureDomainAssessment.java), but no real infrastructure mapping exists; RG-07 remains BLOCKED.
- [x] Observation gaps, stale intervals, and source-level collection failures outside the tested RG-08 path. `ObservationGapAnalyzer` emits `SOURCE_FAILURE`, `SOURCE_PARTIAL`, and `SOURCE_UNAVAILABLE` findings with evidence references; see [observation gaps](observation-gaps.md#source-level-collection-findings-p148), [ObservationGapAnalyzerTest](../src/test/java/com/recoveryguard/evidence/ObservationGapAnalyzerTest.java), and passing [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Unit/CI evidence only; real-cluster scenario evidence outside RG-08 is not claimed.
- [ ] Transaction coordinator and transaction-state evidence required by RG-09. The evidence contract is documented in [TransactionEvidenceContract](../src/main/java/com/recoveryguard/evidence/TransactionEvidenceContract.java) and [blockers](blockers.md), but the Observer does not collect this evidence and the transactional workload/verifier is unavailable; RG-09 remains BLOCKED.

### Runtime behaviour

- [x] Handle Kafka broker restart and temporary endpoint loss. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Reconnect after transient network failure with bounded backoff. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Apply per-request and overall investigation deadlines. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Handle authorization failure without endless retries. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Handle malformed or partial Admin API responses safely. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Shut down cleanly and close Admin clients and database connections. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Avoid unbounded memory growth during long captures. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Prevent concurrent runs from corrupting or mixing evidence. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Report observer health separately from Kafka health. See [Observer runtime resilience](observer.md#4-runtime-resilience) and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).

## 6. Lab and experiment engineering

- [x] Provide isolated Compose profiles for scenarios that fit on one host. See [Lab three-broker profile](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docker-compose.yml), [six-broker profile](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docker-compose.rg02.yml), and retained Lab runs.
- [ ] Provide separate profiles or documented infrastructure for six-broker reassignment, dedicated controllers, and separate storage.
- [x] Keep the default local profile safe for development and clearly label its limits. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Use non-compacted topics and sufficient retention for the experiment window. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Confirm initial replica assignment and ISR before every fault. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Verify the intended target is the component being failed. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Record fault start and end from an independent source. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Make cleanup safe when the runner is interrupted. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Preserve producer logs, ledger, verifier report, evidence bundle, topology description, and broker logs. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Make artifact upload fail when required evidence is missing. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Provide a way to inspect and download every evidence artifact. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.
- [x] Keep experiment runs isolated from parallel runs. See the [pinned Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/stage-3.6-scenario-specification.md), applicable workflows, and retained evidence artifacts.

## 7. Security requirements

### Research prototype minimum

- [x] No secrets in source, committed files, logs, reports, or CI output. See the [Security minimum workflow](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947) and [Gitleaks job](../.github/workflows/security-minimum.yml).
- [ ] Local plaintext listeners bind only to local or isolated test networks.
- [ ] The Lab is never used with production data.
- [x] Sensitive Kafka configuration values are redacted. See [Observer operational security](observer.md#10-operational-security), [CLI reference](cli.md#options), and [Security minimum run](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).
- [x] Evidence files and databases have documented access controls. See [Observer evidence file access controls](observer.md#13-evidence-file-access-controls).
- [x] Dependencies are checked for known vulnerabilities. See [Security minimum workflow](../.github/workflows/security-minimum.yml) and passing [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).

### Production release gate

- [ ] TLS and supported SASL modes are tested against a real secured Kafka profile. Client-property validation and secret indirection are unit-tested, but the real secured Kafka profile has not been run; see [kafka security](kafka-security.md).
- [ ] Least-privilege Kafka ACLs are documented and tested for every Admin API operation. The ACL matrix is documented in [kafka security](kafka-security.md#4-least-privilege-admin-api-permission-matrix); real secured-cluster ACL verification is pending.
- [ ] Secret injection and rotation are documented and tested. Documentation and configuration unit tests exist in [kafka security](kafka-security.md#2-secret-injection), but real credential-rotation testing against a secured broker has not been run.
- [x] Evidence at rest is protected using an approved encryption model. The boundary and key model are defined in [evidence security](evidence-security.md#1-encryption-boundary-and-key-model): host-volume encryption for database files and built-in authenticated `RGXENC1` AES-256-GCM for portable exports. Encryption/key-failure tests pass in [EvidenceEncryptionTest](../src/test/java/com/recoveryguard/security/EvidenceEncryptionTest.java) and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Host-volume encryption remains an operator control not exercised by repository tests.
- [x] Evidence export and deletion controls are implemented. See [EvidenceLifecycleService](../src/main/java/com/recoveryguard/persistence/EvidenceLifecycleService.java), [EvidenceLifecycleMain](../src/main/java/com/recoveryguard/observer/EvidenceLifecycleMain.java), [evidence security](evidence-security.md#2-export-and-deletion-semantics), [EvidenceLifecycleCliTest](../src/test/java/com/recoveryguard/observer/EvidenceLifecycleCliTest.java), [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java), passing [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479), and passing [Security minimum](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593760).
- [x] Access to investigations and reports is authenticated and authorized. The approved local deployment authenticates through the operating-system account and file permissions, and the role policy gates lifecycle actions; see [evidence security](evidence-security.md#3-authentication-authorization-and-roles), [EvidenceAccessControlTest](../src/test/java/com/recoveryguard/security/EvidenceAccessControlTest.java), [EvidenceLifecycleCliTest](../src/test/java/com/recoveryguard/observer/EvidenceLifecycleCliTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). There is no network service, SSO, or multi-user session layer; OS identity remains the authentication boundary.
- [x] Audit events cover access, export, deletion, and configuration changes. Append-only audit events and role-denial records are implemented in [EvidenceLifecycleService](../src/main/java/com/recoveryguard/persistence/EvidenceLifecycleService.java), [EvidenceLifecycleMain](../src/main/java/com/recoveryguard/observer/EvidenceLifecycleMain.java), and [RecoveryCaptureMain](../src/main/java/com/recoveryguard/observer/RecoveryCaptureMain.java); covered by [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java), [EvidenceLifecycleCliTest](../src/test/java/com/recoveryguard/observer/EvidenceLifecycleCliTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Threat model covers malicious evidence, compromised credentials, tampered storage, and denial-of-service inputs. See the threat-to-mitigation/test table in [evidence security](evidence-security.md#5-threat-model) and supporting [RecordEvidenceBoundaryTest](../src/test/java/com/recoveryguard/observer/RecordEvidenceBoundaryTest.java), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Residual risks remain documented.
- [x] Vulnerability reporting and dependency update policy are defined. See [vulnerability policy](vulnerability-policy.md) and passing [Security minimum](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593760) (Gitleaks, OSV, SpotBugs).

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

- [x] Version the database schema and report schema. SQLite schema v6 and CLI report schema v5 are implemented. See [persistence lifecycle](persistence-lifecycle.md#1-schema-versions-and-compatibility-policy), [report schema](report-v5.schema.json), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Define migration and rollback behaviour. See [persistence lifecycle](persistence-lifecycle.md#2-migration-and-rollback-behaviour), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Migrations are forward-only and transactional; downgrade requires restore from backup.
- [x] Define database locking and concurrent-writer behaviour. See [persistence lifecycle](persistence-lifecycle.md#3-writer-model-and-locking), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java) (concurrent-writer test), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Define retention, cleanup, and disk-full behaviour. See [persistence lifecycle](persistence-lifecycle.md#4-retention-cleanup-and-disk-full-behaviour), [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Disk-full was exercised with a failing SQLite write trigger, not physical volume exhaustion.
- [x] Define export format and integrity verification after export. See [persistence lifecycle](persistence-lifecycle.md#5-portable-export-format-and-verification), [EvidenceLifecycleService](../src/main/java/com/recoveryguard/persistence/EvidenceLifecycleService.java), [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java), [EvidenceLifecycleCliTest](../src/test/java/com/recoveryguard/observer/EvidenceLifecycleCliTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Define backup and restore procedures. See the runbook in [operations runbooks](runbooks.md#5-backup-and-restore), [persistence lifecycle](persistence-lifecycle.md#6-backup-and-restore), [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java) (online backup, restore, corrupt-backup rejection), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Test recovery from interrupted writes and corrupted evidence. See [persistence lifecycle](persistence-lifecycle.md#7-interrupted-writes-and-corrupted-evidence), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java), [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java), [SQLiteEvidenceStoreTest](../src/test/java/com/recoveryguard/persistence/SQLiteEvidenceStoreTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Tests cover failed-write rollback, restart interruption marking, corrupted stored evidence, corrupt backups, and malformed exports; uncommitted WAL frames remain resolved by SQLite.
- [x] Keep evidence outside the Kafka cluster under investigation. See [architecture persistence boundary](architecture.md#8-persistence-and-evidence-integrity) and [Observer operations](observer.md#10-operational-security).
- [x] State that hashes alone do not provide source authenticity or tamper-proof storage. See [architecture persistence limits](architecture.md#8-persistence-and-evidence-integrity) and [validation contract](validation-contract.md#32-stored-evidence-integrity).

## 10. API, CLI, and user-facing output

- [x] Publish a stable CLI configuration reference. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Define exit codes for pass, failure, inconclusive, invalid input, and execution error. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Publish a versioned machine-readable report schema. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Validate reports against a schema in tests. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Include investigation ID, cluster ID, time range, product version, Kafka version, scope, checks, evidence references, limitations, and verdicts. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Provide clear distinction between recovery status and data-integrity status. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Provide human-readable summary and machine-readable output. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Ensure output never claims more than the evidence proves. See [CLI reference](cli.md), [report schema v5](report-v5.schema.json), and [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Define backward compatibility and schema migration policy. See [persistence lifecycle](persistence-lifecycle.md#1-schema-versions-and-compatibility-policy), [release policy](release-policy.md#1-versioning-policy), [PersistenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/PersistenceLifecycleTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). SQLite schema v3–v6 migrations are tested; newer or older unsupported versions are rejected.

## 11. Build, CI, and supply chain

- [x] Product build and unit tests pass on the supported JDK. Java 17 Maven build and tests passed in [run 49321002149](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Lab ground-truth build and tests pass. The pinned Lab ground-truth Maven build passed in the RG-02 job of [P13 run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [ ] Shell scripts pass syntax checks and lint checks.
- [x] Compose profiles pass health checks. The pinned Kafka 4.4.0 Lab profiles started with Docker Compose health checks in [P13 run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048); the RG-02 job completed successfully.
- [x] The P13 RG-02 Product/Lab integration passes against the pinned Lab commit. Three repetitions passed in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). The RG-00/RG-01/RG-06/RG-08 Product integration job remains open.
- [ ] All required scenario workflows pass.
- [x] CI preserves required evidence even when a scenario fails. See P13 artifact upload steps in [workflow](../.github/workflows/p13-integration.yml) and retained artifacts in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] CI fails if required evidence is absent or incomplete. The P13 workflow uses `if-no-files-found: error`; scenario scripts assert required evidence files. See [workflow](../.github/workflows/p13-integration.yml).
- [x] CI tests the read-only Observer boundary. See [ObserverAdminReadOnlyBoundaryTest](../src/test/java/com/recoveryguard/observer/ObserverAdminReadOnlyBoundaryTest.java) and passing [Security minimum run](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).
- [x] CI tests malformed, stale, partial, and mismatched evidence. See [RecordEvidenceBoundaryTest](../src/test/java/com/recoveryguard/observer/RecordEvidenceBoundaryTest.java) and passing [Product Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] CI runs dependency and static security checks. See [Security minimum workflow](../.github/workflows/security-minimum.yml) and passing [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947).
- [x] Workflow actions and external dependencies are pinned or controlled. See full-commit action pins and the Lab SHA pin in [P13 workflow](../.github/workflows/p13-integration.yml).
- [x] Workflow timeouts and concurrency rules prevent stale or conflicting runs. See timeout and concurrency rules in [P13 workflow](../.github/workflows/p13-integration.yml) and [Observer workflow](../.github/workflows/observer-integration.yml).
- [x] The compatibility matrix names the exact Product test head and Lab commit used. See [compatibility matrix](compatibility.md) and [P13 integration run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).

## 12. Packaging, deployment, and operations

### Research prototype

- [x] Build a runnable Product JAR. See [CLI reference](cli.md), [README](../README.md), and the successful [P13 RG-02 integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] Build a runnable Lab ground-truth JAR. See [CLI reference](cli.md), [README](../README.md), and the successful [P13 RG-02 integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] Document prerequisites and exact commands. See [CLI reference](cli.md), [README](../README.md), and the successful [P13 RG-02 integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] Document the supported local topology and its limits. See [CLI reference](cli.md), [README](../README.md), and the successful [P13 RG-02 integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [x] Provide example configuration with no real secrets. See [CLI reference](cli.md), [README](../README.md), and the successful [P13 RG-02 integration](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).
- [ ] Provide sample reports and evidence bundles.

### Production release gate

- [x] Define the supported deployment model. The current product is a local Java CLI, not a distributed Agent platform. See [operations](operations.md#1-deployment-model), [compatibility](compatibility.md#support-matrix-p147), and [support policy](support-policy.md).
- [x] Provide a container image only after the runtime and security model are defined. Decision: no container image is provided for this release; the local CLI deployment boundary is defined in [operations](operations.md#container-image-decision), and no container support is claimed.
- [ ] Define installation, upgrade, rollback, and uninstall procedures. Procedures are defined in [operations runbooks](runbooks.md), but the clean-environment installation/upgrade/rollback exercise required by the P14 plan has not been retained in CI or a production-like environment.
- [x] Define health checks, logs, metrics, and alerting. See [operations](operations.md#3-health-checks), [operations telemetry](operations.md#4-structured-telemetry), [operations alerting](operations.md#5-alerting), [RecoveryCaptureMainTest](../src/test/java/com/recoveryguard/observer/RecoveryCaptureMainTest.java), and passing [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Alerting is operator policy; there is no built-in metrics endpoint, alert-manager integration, or JSON-lines application log.
- [x] Define backup, restore, retention, and incident response. See [operations runbooks](runbooks.md#5-backup-and-restore), [runbooks retention](runbooks.md#6-retention-and-cleanup), [runbooks incident response](runbooks.md#7-incident-response), [persistence lifecycle](persistence-lifecycle.md), [EvidenceLifecycleTest](../src/test/java/com/recoveryguard/persistence/EvidenceLifecycleTest.java), and [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Define supported Kafka distributions, broker versions, authentication modes, and topologies. See the support matrix in [compatibility](compatibility.md#support-matrix-p147), with tested, compatible-but-untested, unsupported, and BLOCKED states recorded on the exact revisions.
- [ ] Publish a version, changelog, license, SBOM, and release artifacts. Version, changelog, licence, SBOM/release tooling, and policy exist in [release policy](release-policy.md), [CHANGELOG](../CHANGELOG.md), and [LICENSE](../LICENSE), but no release workflow run, signed artifact, or published release exists; release workflow execution and signing remain pending.
- [x] Publish known limitations and support policy. See [support policy](support-policy.md) and the limitations in [compatibility](compatibility.md) and [operations](operations.md#6-limitations). This is a research-prototype support statement, not a production SLA.

## 13. Documentation and project governance

- [x] Product architecture matches the code. See [Product architecture](architecture.md) and the Product implementation at [main commit 05760df](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a).
- [ ] Lab architecture matches the actual Compose and external profiles.
- [ ] Scenario specification matches the current scripts and workflows.
- [x] Validation contract, decision table, code, and tests agree. See [validation contract](validation-contract.md), [decision table](engine-decision-table.md), [VerdictEngine](../src/main/java/com/recoveryguard/engine/VerdictEngine.java), and passing [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149).
- [x] Compatibility claims have integration evidence for the exact tested cases. Untested cases remain excluded. See [compatibility matrix](compatibility.md).
- [x] Current implementation is separate from target architecture. See [Product architecture, Section 11](architecture.md#11-target-architecture--not-implemented).
- [x] Every incomplete requirement is marked OPEN or BLOCKED with a reason and owner. See the complete [status register](status.md), generated from every unchecked DoD item.
- [ ] No document describes a simulation as a real failure-domain test.
- [x] No document states that the current project is suitable for production use. See [README](../README.md), [architecture](architecture.md), and [final report](final-report.md).
- [ ] Contribution guidance matches the active project-owner workflow.

**Change-control rule:** All changes must use a short-lived branch and a pull request. Direct commits to `main` are not permitted.

## 14. Current audit baseline — 2027-01-01

This section records current main revisions, the Lab commit pinned by P13, and the latest verified workflows. A cancelled, skipped, failed, or in-progress workflow is not a pass.

Current source revisions:
- Product main: [97622afc0bd5adcd4d5d4878c2e619167c95b514](https://github.com/KrishCodesw/recoveryguard/commit/97622afc0bd5adcd4d5d4878c2e619167c95b514), after merging PRs #43, #44, and #45.
- P13 workflow Lab pin: [a19d86b30ee9042370962bec3a15d46a0eff55fd](https://github.com/KrishCodesw/recoveryguard-lab/commit/a19d86b30ee9042370962bec3a15d46a0eff55fd). Current recorded Lab main is listed in [compatibility.md](compatibility.md).

### Product repository

- [x] Product and Lab are separate repositories.
- [x] Product implements operational metadata evidence models and collector support for reassignment, log-directory, and source-level collection evidence. See [Observer operations](observer.md), [recovery evidence](recovery-evidence.md), and main [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479). Real Kafka integration for these advanced sources remains open under L130–L132.
- [x] Product persists evidence in SQLite schema v6 and emits CLI report schema v5. See [persistence lifecycle](persistence-lifecycle.md) and main [Maven CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479).
- [x] Product Maven CI passed on Product main in [run 53103593479](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479): 259 tests, 0 failures, 0 errors, 0 skipped; shaded JAR built and `--help` smoke test passed.
- [x] Product KRaft quorum integration passed on Product main in [run 53103593762](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593762). Evidence artifact `kraft-quorum-evidence-53103593762-1` was retained.
- [x] Product Security minimum workflow passed on Product main in [run 53103593760](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593760): read-only Admin API boundary, Gitleaks secret scan, OSV dependency scan, and SpotBugs static analysis.
- [x] Synthetic metadata benchmark workflow passed on Product main in [run 53103593409](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593409). Artifacts `observer-synthetic-benchmark` retained `small` and `medium` summaries and raw results. This is synthetic in-process evidence only; it is not a real Kafka/Lab workload benchmark, so L193–L202 remain open.
- [x] P13 RG-02 three-run Product/Lab evidence comparison passed on the PR #45 head in [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132), retaining artifact `p13-rg02-evidence-53103089132-1`. RG-04 and RG-05 live Product/Lab integration also passed in that run, retaining artifact `p13-rg04-rg05-evidence-53103089132-1`. These are PR-head runs, not post-merge main runs.
- [x] Historical Product/Lab integrations passed five RG-06 evaluations in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and five RG-08 comparisons in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604).
- [ ] P13 RG-00, RG-01, RG-06, and RG-08 Product integration job failed on the PR #44 and PR #45 heads in [run 53103089094](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089094) and [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132). The run retained artifact `p13-observer-evidence-53103089132-1`, but the job failure is not a pass.
- [ ] Post-merge Observer integration on Product main failed in [run 53103593485](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593485). The RG-00 failure capture failed the required gap assertion because `MISSING_POLL` was reported when poll starts exceeded cadence; the report recorded `recoveryVerdict=INCONCLUSIVE`. Artifact `observer-integration-evidence-53103593485-1` was retained; the artifact is not a scenario pass.
- [ ] P13 complete seven-scenario integration gate was skipped in the PR #45 run; complete integration acceptance remains open. See [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132).
- [x] A stable public service API is not defined. The version 5 JSON report, telemetry schema v1, and evidence export format v1 are versioned CLI/offline contracts, not a public service API. See [release policy](release-policy.md#2-public-api-decision).
- [x] RG-04 and RG-05 have accepted three-run Lab evidence. RG-04 is accepted for the dedicated-controller experiment; RG-05 is accepted for network isolation only.
- [ ] Detailed compatibility remains limited to the exact tested Kafka 4.4.0, JDK 17, and Docker Compose profiles in [docs/compatibility.md](compatibility.md). The expanded matrix records all other combinations as compatible-but-untested, unsupported, or BLOCKED.
- [ ] Level B security, deployment, support, and operating controls remain open: real secured Kafka integration (L181–L183), real performance/scale benchmarks (L193–L202), clean-environment operations validation (L260), and published/signed release artifacts (L264) are not retained, and RG-03/RG-07/RG-09 remain BLOCKED.

### Lab repository

- [x] RG-00 passed three isolated 10,000-record repetitions; 30,000/30,000 confirmed writes were preserved ([run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)).
- [x] RG-01 passed three isolated 10,000-record repetitions; 30,000/30,000 confirmed writes were preserved ([run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)).
- [x] RG-02 passed three isolated 32,000-record repetitions; 96,000/96,000 confirmed writes were preserved ([run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)).
- [x] RG-06 passed five isolated acknowledgement-uncertainty repetitions ([run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)).
- [x] RG-08 passed five isolated observation-gap repetitions ([run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838)).
- [ ] RG-03 is BLOCKED: separate broker data and KRaft metadata storage and a controlled volume failure are not available.
- [x] RG-04 passed three isolated dedicated-controller repetitions in [Lab run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526). Evidence artifact `rg04-evidence-49649246526-1` (ID `16933112068`) was retained.
- [x] RG-05 passed three isolated network-isolation repetitions in [Lab run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386). Evidence artifact `rg05-elr-recovery-evidence` (ID `16933106146`) was retained. The earlier failed attempt remains historical evidence.
- [ ] RG-07 is BLOCKED: separate physical or cloud failure domains are not available.
- [ ] RG-09 is BLOCKED: transactional workload, coordinator failure procedure, and independent `read_committed` verifier are not available.

### Level A disposition

Level A is **not signed off**. The Lab repetition gate for RG-04 and RG-05 is closed. Current Product Observer integration and the RG-00/RG-01/RG-06/RG-08 Product integration job are failing, and RG-03, RG-07, and RG-09 remain blocked by missing infrastructure or test systems.

### Level B disposition

Level B is **not complete and not production-approved**. Merged P14 implementation and documentation close the evidence-contract and local lifecycle/security definition items listed in the checklist above with passing main Maven CI, Security minimum, KRaft integration, and synthetic benchmark runs. Items requiring real secured Kafka profiles, real Kafka/Lab workload benchmarks, clean-environment operational validation, published/signed release artifacts, or unavailable external infrastructure remain unchecked.

The [Final Experiment Report](final-report.md) gives the objective, topology, repetitions, result, evidence, claim limits, and built-versus-target architecture for each scenario.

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
