# Validation Contract

**Component:** Stage 4 Validation Engine  
**Status:** Internal validation implementation is merged; public API and production profile remain under review  
**Implementation baseline:** Product PR #13 and Lab PR #6, merged to `main`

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
- topic and partition metadata;
- partition leaders;
- assigned replicas;
- in-sync replicas (ISR);
- topic configuration metadata;
- observation timestamps and observed metadata changes.

This evidence can support claims about the metadata state observed by RecoveryGuard.

It cannot prove:

- that every acknowledged record is present;
- that a record payload is unchanged;
- that an acknowledged write survived a failure;
- that an application transaction or business invariant is correct.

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
| `VIOLATION_PROVEN` | An `INTEGRITY_PROOF` check has evidence that proves its declared integrity invariant was violated |
| `INCONCLUSIVE` | Evidence is missing, incomplete, stale, or conflicting; the condition cannot be decided |
| `ERROR` | The check could not execute because of an execution or dependency error |
| `NOT_RUN` | The check was not executed |
| `WARN` | Optional advisory information only |

A metadata check must not return `VIOLATION_PROVEN` for record loss or acknowledged-write loss. Metadata alone cannot prove those claims.

The check outcome model and the overall verdict model are separate contracts. `VIOLATION_PROVEN` remains limited to an integrity-proof check. Do not use it as a substitute for a failed recovery-state check.

The approved verdict model includes a separate `RECOVERY_FAILURE` verdict. The evidence conditions that prove a recovery failure, and the check-level representation required to support that verdict, must be specified before the corresponding evaluator is implemented.

## 5. Candidate check catalogue

The following check IDs are implemented in the current internal validation profile. These IDs and their semantics are controlled contracts. They are not yet a stable public API.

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

The approved internal verdict values are:

- `RECOVERY_VALIDATED`
- `RECOVERY_FAILURE`
- `DATA_INTEGRITY_FAILURE`
- `INCONCLUSIVE`
- `VALIDATION_ERROR`

They are not yet a stable external API or customer report schema.

### 6.1 Validation scopes

RecoveryGuard must report metadata recovery validation and data integrity validation as separate scopes.

- `RECOVERY_VALIDATED` means that the approved metadata recovery checks passed for the declared recovery scope. It does not mean that acknowledged records were preserved.
- `RECOVERY_FAILURE` means that approved evidence proves that the declared recovery condition failed.
- `DATA_INTEGRITY_FAILURE` means that independent record-level evidence proves that the declared data integrity invariant was violated.
- A metadata-only investigation must not report data integrity as validated.
- If the investigation has no approved independent record-level evidence, data integrity remains unassessed. The report must make this limit clear.
- A failure in one scope must not be silently re-labelled as a failure in the other scope.

The exact result schema for carrying both scopes will be defined before the external report/API contract is approved.

### 6.2 Approved decision record

| ID | Decision | Approved resolution |
|---|---|---|
| `DEC-01_ERROR_VS_INCONCLUSIVE_PRECEDENCE` | Required checks include both `ERROR` and `INCONCLUSIVE` or `NOT_RUN` | Preserve every check result. Return `VALIDATION_ERROR` as the overall verdict when a required check has `ERROR`; retain all inconclusive and not-run results as visible check-level findings. If there is no required error but at least one required check is inconclusive or not run, return `INCONCLUSIVE`. |
| `DEC-02_EMPTY_CHECK_LIST` | The engine receives no checks | Return `INCONCLUSIVE`. An empty check list must never produce a positive verdict. |
| `DEC-03_SEPARATE_VALIDATION_SCOPES` | Whether a positive recovery verdict requires an integrity-proof check | Use separate metadata recovery and data integrity scopes. Metadata recovery may be validated without claiming data integrity. Data integrity must remain unassessed unless independent record-level evidence is evaluated. |

These decisions are implemented in the current `VerdictEngine`. The engine has no runtime `OpenDecisionException` guards for them. The tests and decision table must remain aligned with this behaviour.

No downstream component may interpret `RECOVERY_VALIDATED` as proof of record integrity.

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
| Pure verdict decision function | Implemented |
| Separate recovery and data-integrity verdict scopes | Implemented |
| Check-level evidence references and limitations | Implemented |
| Metadata evidence evaluators | Implemented |
| External record-integrity evidence loader and evaluator | Implemented |
| `RECOVERY_FAILURE` verdict selection from a proven recovery check | Implemented |
| Public API and production validation profile | Not finalized |

A metadata recovery verdict does not prove record integrity. The record-integrity evaluator accepts a separate evidence bundle. It returns an inconclusive check when producer outcomes are unknown or readback coverage is incomplete. A complete metadata capture with no observed broker return, leader transition, or replica return to ISR reports `RECOVERY_NOT_OBSERVED`; an incomplete capture remains `INCONCLUSIVE`.
