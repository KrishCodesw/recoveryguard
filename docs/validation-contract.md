# Validation Contract

**Component:** Stage 4 Validation Engine  
**Status:** Draft for project-owner review  
**Implementation baseline:** Stage 4 PR #10, merged to `main`

## 1. Purpose

This contract defines the boundary between evidence collection, evidence validation, and verdict selection.

RecoveryGuard validates evidence collected after a Kafka recovery event. It does not select, block, or execute recovery actions.

The Validation Engine must make three things explicit:

1. What evidence a check requires.
2. What the check can prove.
3. What remains unknown after the check runs.

This document is a design contract. Candidate checks below are not approved product rules until they are reviewed and accepted.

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
| `kind` | `EVIDENCE_GATE`, `INTEGRITY_PROOF`, or `ADVISORY` |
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

The current model has no general `RECOVERY_FAILURE` outcome. Do not use `VIOLATION_PROVEN` as a substitute for a failed availability or recovery-state check. This is a contract gap that requires an explicit design decision before such checks can produce a negative recovery verdict.

## 5. Candidate check catalogue

The following checks are candidates for the first metadata validation profile. Their identifiers and exact required/optional status remain subject to review.

| Candidate ID | Kind | Proposed condition | Evidence required | Failure interpretation |
|---|---|---|---|---|
| `EVIDENCE_CAPTURE_COMPLETED` | `EVIDENCE_GATE` | Investigation completed; expected observations and timeline were persisted; stored hashes verified | Investigation status, observation records, timeline records, hash result | Inconclusive if evidence is incomplete; error if validation cannot execute |
| `EVIDENCE_CLUSTER_IDENTITY_STABLE` | `EVIDENCE_GATE` | All observations and timeline entries identify the same Kafka cluster | Cluster IDs from all snapshots and timeline | Inconclusive if identity cannot be established; conflicting identity must be reported |
| `EVIDENCE_OBSERVATION_COVERAGE` | `EVIDENCE_GATE` | Captured observation indexes are complete for the requested capture | Requested count, persisted indexes, timeline-to-observation references | Inconclusive when expected observations are missing |
| `METADATA_FINAL_LEADER_PRESENT` | `EVIDENCE_GATE` | Every in-scope partition has a leader in the final observation | Final partition snapshot | Inconclusive when a leader is absent or the snapshot is incomplete |
| `METADATA_FINAL_LEADER_IN_ISR` | `EVIDENCE_GATE` | Each observed final leader belongs to that partition's final ISR | Final leader and ISR sets | Inconclusive when metadata is inconsistent or insufficient |
| `RECORD_ACKNOWLEDGEMENTS_PRESERVED` | `INTEGRITY_PROOF` | Every acknowledged write in the declared test or application scope is present and correct | Independent expected-write ledger and independently observed records | Proven violation only when the evidence proves the declared invariant was violated |

The record-level candidate is not implemented by the Observer. It is shown to define the evidence required for that claim, not to imply that RecoveryGuard currently has a customer integration.

## 6. Verdict contract and unresolved decisions

The current internal verdict values are:

- `RECOVERY_VALIDATED`
- `DATA_INTEGRITY_FAILURE`
- `INCONCLUSIVE`
- `VALIDATION_ERROR`

They are not yet a stable external API or customer report schema.

The current engine decision table is implemented as a prototype. These three decisions remain open:

| ID | Decision | Required before |
|---|---|---|
| `OPEN-01_ERROR_VS_INCONCLUSIVE_PRECEDENCE` | Precedence when required checks include both `ERROR` and `INCONCLUSIVE` or `NOT_RUN` | Any production verdict contract |
| `OPEN-02_EMPTY_CHECK_LIST` | Meaning of an empty check list | Any production verdict contract |
| `OPEN-03_REQUIRED_INTEGRITY_PROOF_GATE` | Whether a positive verdict requires at least one required integrity-proof check | Any positive verdict contract |

The engine currently throws `OpenDecisionException` when one of these unresolved decisions affects the result. These exceptions are development guards. They are not product verdicts.

No downstream component may assume an answer to an OPEN decision.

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
- how each non-pass condition maps to the current outcome model;
- any change to verdict values or precedence;
- any change to the three OPEN decisions.

A reviewed pull request must update this contract, the decision table, tests, and implementation together. Do not change verdict semantics as an incidental part of adding evidence traceability.

## 9. Current implementation status

| Capability | Status |
|---|---|
| Immutable check input model | Implemented |
| Pure verdict decision function | Implemented prototype |
| OPEN decision guards | Implemented |
| Check-level evidence and limitation traceability | Implemented |
| Evidence-backed metadata check evaluators | Not implemented |
| Independent record-integrity check integration | Not implemented |
| Approved external verdict/report schema | Not approved |
