# Validation Contract

**Component:** Stage 4 Validation Engine  
**Status:** Internal validation implementation and CLI report schema v5 are implemented; a public service API and production validation profile are not defined  
**Implementation baseline:** Product main commit [05760df](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a)

## 1. Purpose

This contract defines the boundary between evidence collection, evidence validation, and verdict selection.

RecoveryGuard validates evidence collected after a Kafka recovery event. It does not select, block, or execute recovery actions.

The Validation Engine must make three things explicit:

1. What evidence a check requires.
2. What the check can prove.
3. What remains unknown after the check runs.

This document records the approved Stage 4 verdict decisions. Candidate checks below remain proposals until their identifiers, evidence requirements, and required/optional status are approved.

## 2. Processing model

The product uses four separate responsibilities.

| Responsibility | Input | Output | Boundary |
|---|---|---|---|
| Evidence collection | Kafka Admin API | Metadata snapshots | Read-only; no record consumption or writes |
| Evidence persistence | Snapshots and timeline | Stored investigation evidence | Verifies stored evidence against stored hashes |
| Check evaluation | Evidence plus a declared rule | Immutable `CheckResult` | No Kafka, storage, clock, or network access |
| Verdict selection | List of `CheckResult` values | `VerdictResult` | Pure deterministic function |

A check evaluator may read an immutable evidence model supplied by its caller. It must not open Kafka connections or read the SQLite database directly. Collection and storage remain upstream responsibilities.

## 3. Evidence classes and claim limits

### 3.1 Kafka metadata evidence

The current Observer can collect:

- Kafka cluster identity and broker membership;
- broker rack labels returned by Kafka metadata;
- topic and partition metadata, leaders, assigned replicas, and ISR;
- partition ELR and last-known ELR candidate IDs when returned;
- broker-supported and cluster-finalized Kafka feature ranges, source broker ID, and finalized feature epoch;
- KRaft metadata quorum leader, epoch, voters, observers, high watermark, and replica offsets/lag where returned;
- observation timestamps, request timing, source results, poll attempts, and observation-gap findings.

This evidence can support claims about the metadata values observed by RecoveryGuard. It can show a state change between observations when the relevant values differ and the change detector classifies that difference.

It cannot prove:

- that every acknowledged record is present;
- that a record payload is unchanged;
- that an acknowledged write survived a failure;
- that Kafka elected a leader because of a particular cause or ELR rule;
- that an application transaction or business invariant is correct; or
- that a transient state did not occur between observations.

A missing ELR value is unavailable evidence. It is not proof that ELR is disabled. A broker missing from a metadata response is not direct proof that its process is stopped. Quorum and ELR metadata do not replace controlled election or failure-domain tests.

### 3.2 Stored-evidence integrity

SQLite evidence hashes can show that stored payloads match their stored hashes.

They do not prove source authenticity. They do not prove Kafka record integrity.

### 3.3 Independent record-level evidence

Record-level validation requires an independent expected-write source and an observed-record source. Examples include the Lab acknowledgement ledger and a customer-approved application evidence contract.

The product Observer must not become a Kafka record consumer to obtain this evidence. Any future customer integration requires a separate design, explicit permissions, and project-owner approval.

## 4. Check result contract

Each check returns one immutable `CheckResult`.

| Field | Contract |
|---|---|
| `checkId` | Stable, unique identifier for the rule |
| `kind` | `EVIDENCE_GATE`, `RECOVERY_PROOF`, `INTEGRITY_PROOF`, or `ADVISORY` |
| `required` | Whether the check is required by the approved validation profile |
| `outcome` | Result defined by the check contract |
| `evidenceRefs` | Stable references to the exact evidence used |
| `limitations` | Known limits that affect interpretation |

Evidence references must identify the investigation and the exact observation, timeline entry, or independent evidence item. A check must not cite an entire investigation when a narrower reference is available.

Do not put credentials, record payloads, customer secrets, or other sensitive data in evidence references or limitations.

### 4.1 Outcome use

| Outcome | Use |
|---|---|
| `PASS` | The check has sufficient evidence and its stated condition is satisfied |
| `VIOLATION_PROVEN` | A proof check has evidence that proves its declared invariant was violated. For an `INTEGRITY_PROOF` check, this is a record-integrity invariant. For a `RECOVERY_PROOF` check, this is a metadata-recovery invariant. |
| `INCONCLUSIVE` | Evidence is missing, incomplete, stale, or conflicting; the condition cannot be decided |
| `ERROR` | The check could not execute because of an execution or dependency error |
| `NOT_RUN` | The check was not executed |
| `WARN` | Optional advisory information only |

A metadata check must not return `VIOLATION_PROVEN` for record loss or acknowledged-write loss. Metadata alone cannot prove those claims.

The check outcome model and the overall verdict model are separate contracts. A `RECOVERY_PROOF` check may return `VIOLATION_PROVEN` only when the supplied metadata evidence proves the recovery invariant defined by that check and includes an evidence reference. The current `VerdictEngine` maps a proven recovery-proof violation to `RECOVERY_FAILURE`. An `INTEGRITY_PROOF` violation maps separately to `DATA_INTEGRITY_FAILURE`. Do not use a metadata check to prove record loss.

## 5. Selected internal check IDs

The following table lists selected check IDs from the current internal validation profile. The table is not the full set of emitted check IDs. These IDs and their semantics are controlled internal contracts; they are not a stable public service API.

| Candidate ID | Kind | Proposed condition | Evidence required | Failure interpretation |
|---|---|---|---|---|
| `EVIDENCE_CAPTURE_COMPLETED` | `EVIDENCE_GATE` | Investigation completed; expected observations and timeline were persisted; stored hashes verified | Investigation status, observation records, timeline records, hash result | Inconclusive if evidence is incomplete; error if validation cannot execute |
| `EVIDENCE_CLUSTER_IDENTITY_STABLE` | `EVIDENCE_GATE` | All observations and timeline entries identify the same Kafka cluster | Cluster IDs from all snapshots and timeline | Inconclusive if identity cannot be established; conflicting identity must be reported |
| `EVIDENCE_OBSERVATION_COVERAGE` | `EVIDENCE_GATE` | Captured observation indexes are complete for the requested capture | Requested count, persisted indexes, timeline-to-observation references | Inconclusive when expected observations are missing |
| `METADATA_FINAL_LEADER_PRESENT` | `RECOVERY_PROOF` | Every in-scope partition has a leader in the final observation | Final partition snapshot | Inconclusive when a leader is absent or the snapshot is incomplete |
| `METADATA_FINAL_LEADER_IN_ISR` | `RECOVERY_PROOF` | Each observed final leader belongs to that partition's final ISR | Final leader and ISR sets | Inconclusive when metadata is inconsistent or insufficient |
| `RECORD_ACKNOWLEDGEMENTS_PRESERVED` | `INTEGRITY_PROOF` | Every acknowledged write in the declared test or application scope is present and correct | Independent expected-write ledger and independently observed records | Proven violation only when the evidence proves the declared invariant was violated |

The record-level evaluator is implemented for supplied external evidence bundles. It is not implemented inside the Observer: the Observer does not read Kafka records. Customer evidence integrations still require a separate approved contract.

## 6. Verdict contract and approved decisions

The Product CLI report schema is version 5. The JSON report carries separate recovery and data-integrity verdicts. This is a CLI report contract, not a public service API.

The current internal verdict values are:

**Recovery**
- `RECOVERY_VALIDATED`
- `RECOVERY_FAILURE`
- `RECOVERY_NOT_OBSERVED`
- `INCONCLUSIVE`
- `VALIDATION_ERROR`

**Data integrity**
- `NOT_ASSESSED`
- `DATA_INTEGRITY_VALIDATED`
- `DATA_INTEGRITY_FAILURE`
- `INCONCLUSIVE`
- `VALIDATION_ERROR`

### 6.1 Validation scopes

- `RECOVERY_VALIDATED` means the required metadata/recovery checks passed for the declared scope. It does not prove that acknowledged records were preserved.
- `RECOVERY_FAILURE` means a recovery-proof check has evidence for a proven recovery invariant violation.
- `RECOVERY_NOT_OBSERVED` means a complete, usable observation window did not show the required recovery transition. It does not prove that a transient transition did not occur between polls.
- `DATA_INTEGRITY_VALIDATED` means the required independent record-integrity checks passed for the supplied bundle and declared scope.
- `DATA_INTEGRITY_FAILURE` means independent record evidence proves a declared integrity invariant was violated.
- A metadata-only investigation reports data integrity as `NOT_ASSESSED`.
- A failure in one scope is not relabelled as a failure in the other scope.

The current CLI schema and exit codes are documented in [CLI reference](cli.md) and [report schema v5](report-v5.schema.json). The report does not make the internal Java model a public service API.

### 6.2 Implemented decision precedence

The current `VerdictEngine` implements these rules:

| Scope | Condition | Result |
|---|---|---|
| Recovery | Any recovery-proof check has `VIOLATION_PROVEN` | `RECOVERY_FAILURE` |
| Recovery | No proven failure; any required recovery check has `ERROR` | `VALIDATION_ERROR` |
| Recovery | No proven failure or required error; any required recovery check has `INCONCLUSIVE` or `NOT_RUN` | `INCONCLUSIVE` |
| Recovery | No required recovery-proof check is supplied | `INCONCLUSIVE` |
| Recovery | Required evidence is usable and a required recovery-proof check is `NOT_OBSERVED` | `RECOVERY_NOT_OBSERVED` |
| Recovery | All required recovery checks pass and a required recovery-proof check is supplied | `RECOVERY_VALIDATED` |
| Data integrity | Any integrity-proof check has `VIOLATION_PROVEN` | `DATA_INTEGRITY_FAILURE` |
| Data integrity | No required integrity-proof check is supplied | `NOT_ASSESSED` |
| Data integrity | No proven violation; a required integrity check has `ERROR` | `VALIDATION_ERROR` |
| Data integrity | No proven violation or required error; a required integrity check has `INCONCLUSIVE` or `NOT_RUN` | `INCONCLUSIVE` |
| Data integrity | All required integrity checks pass | `DATA_INTEGRITY_VALIDATED` |

Check IDs must be unique. Required recovery checks are evidence gates and recovery-proof checks. Required integrity checks are integrity-proof checks. Optional advisory results do not block a positive verdict. A proven violation from a proof check is not ignored because the check is optional.

The engine preserves all check results, evidence references, and limitations. It does not infer that record integrity follows from metadata recovery.

## 7. Required properties of check evaluators

Every check evaluator must:

1. Be deterministic for the same immutable inputs.
2. Have no Kafka, network, database, filesystem, clock, logging, or mutable global dependency.
3. Declare its required evidence and evidence scope.
4. Return stable check IDs.
5. Include exact evidence references for every non-trivial result.
6. Include limitations where the evidence cannot support a stronger claim.
7. Distinguish insufficient evidence from execution errors.
8. Never infer causality from timeline sequence alone.
9. Never infer record integrity from broker, leader, replica, or ISR metadata.
10. Have unit tests for pass, insufficient evidence, conflicting evidence, and invalid input.

## 8. Change control

Before implementation, the project owner must approve:

- the first validation profile and its check IDs;
- the required/optional status of each check;
- the evidence scope and exact pass condition;
- how recovery-failure evidence maps to check outcomes and the `RECOVERY_FAILURE` verdict;
- the result schema that carries metadata recovery and data integrity scopes separately;
- the approved non-pass mappings and verdict precedence.

A reviewed pull request must update this contract, the decision table, tests, and implementation together. Do not change verdict semantics as an incidental part of adding evidence traceability.


### Producer outcome contradictions

The record-integrity evaluator uses the complete Lab evidence bundle. A record outcome of `UNKNOWN` remains unresolved even when the record appears in readback. Product must not convert that result into an acknowledgement or a loss claim.

A record outcome of `NOT_ACKNOWLEDGED` represents a definitive rejected send in the current Lab contract. If that record ID appears in a complete post-recovery readback, the producer ledger and readback contradict each other. Product reports an integrity violation. This rule does not apply to an `UNKNOWN` outcome.

The Lab records repeated or conflicting producer outcome events as contradictory. The exported outcome for that record is `UNKNOWN`, and Lab verification is `INCONCLUSIVE`. The Product evaluator must not infer a confirmed acknowledgement from the presence of a record alone.

## 9. Current implementation status

| Capability | Status |
|---|---|
| Immutable check input model | Implemented |
| Pure, deterministic verdict decision function | Implemented |
| Separate recovery and data-integrity verdicts | Implemented |
| Check-level evidence references and limitations | Implemented |
| Metadata evidence evaluators | Implemented |
| External record-integrity evidence loader and evaluator | Implemented |
| JSON report schema v5 and CLI exit-code contract | Implemented |
| Stable public service API and production validation profile | Not defined |

A metadata recovery verdict does not prove record integrity. The record-integrity evaluator accepts a separate evidence bundle. It returns an inconclusive check when producer outcomes are unknown or readback coverage is incomplete. A complete capture with no observed recovery transition can report `RECOVERY_NOT_OBSERVED`; an incomplete capture remains `INCONCLUSIVE`.

See [Final Experiment Report](final-report.md) for the tested scenario scope and limitations.
