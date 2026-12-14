# Verdict Engine Decision Table

**Component:** `VerdictEngine`  
**Status:** Implemented internal decision model; the Product CLI report contract is schema v5. No public service API is defined.

## 1. Purpose

The VerdictEngine is a pure Java decision function. It evaluates immutable `CheckResult` values and returns separate recovery and data-integrity verdicts.

It does not connect to Kafka, read evidence, access storage, inspect the clock, log, or use network services. Evidence collection and check evaluation remain upstream responsibilities.

## 2. Verdict scopes

Recovery and data integrity are separate scopes.

| Scope | Verdict values | Meaning |
|---|---|---|
| Recovery | `RECOVERY_VALIDATED`, `RECOVERY_FAILURE`, `RECOVERY_NOT_OBSERVED`, `INCONCLUSIVE`, `VALIDATION_ERROR` | Whether the required metadata/recovery proof checks pass for the declared recovery scope |
| Data integrity | `NOT_ASSESSED`, `DATA_INTEGRITY_VALIDATED`, `DATA_INTEGRITY_FAILURE`, `INCONCLUSIVE`, `VALIDATION_ERROR` | Whether independent record-level evidence proves the declared record-integrity conditions |

`RECOVERY_VALIDATED` does not mean that acknowledged records were preserved. Data integrity remains `NOT_ASSESSED` when no required integrity check is supplied.

## 3. Input model

A decision uses a list of immutable `CheckResult` values:

- `checkId` identifies the check.
- `Kind` is `RECOVERY_PROOF`, `EVIDENCE_GATE`, `INTEGRITY_PROOF`, or `ADVISORY`.
- `required` indicates whether the check is required in its scope.
- `Outcome` records the check result.
- A proven violation requires at least one evidence reference.
- Limitations are retained in the final result.

Check IDs must be unique. Advisory checks must be optional. `WARN` is only valid for optional advisory checks. `NOT_OBSERVED` is only valid for a recovery-proof check. `VIOLATION_PROVEN` is only valid for a proof check and requires evidence.

## 4. Recovery decision behaviour

Only required `RECOVERY_PROOF` and `EVIDENCE_GATE` checks affect the recovery verdict.

| Condition | Recovery verdict |
|---|---|
| Any `RECOVERY_PROOF` check has `VIOLATION_PROVEN` | `RECOVERY_FAILURE` |
| No proven recovery failure; a required recovery check has `ERROR` | `VALIDATION_ERROR` |
| No proven failure or required error; a required recovery check is `INCONCLUSIVE` or `NOT_RUN` | `INCONCLUSIVE` |
| No required recovery proof check is supplied | `INCONCLUSIVE` |
| Required evidence is complete, but the required recovery-transition check returns `NOT_OBSERVED` | `RECOVERY_NOT_OBSERVED` |
| All required recovery checks pass and a recovery transition was observed | `RECOVERY_VALIDATED` |

A proven recovery failure takes precedence over a later execution error. An evidence gate alone cannot prove that Kafka recovered correctly.

### Observation-window and unclassified-change gate

The required `UNCLASSIFIED_METADATA_CHANGE` evidence gate is `INCONCLUSIVE` when two snapshots differ in a field that has no classified detector. The check references the investigation snapshots and the unclassified timeline entries. The snapshots remain the source evidence; the event does not claim a transition or cause.

A missing poll index, failed poll, partial source result, conflicting sample, or stale sample must block recovery checks that depend on that observation window. The capture path persists poll attempts in SQLite schema v4, records per-Admin-API source status and request timing, and evaluates configured cadence and maximum sample age. The required `EVIDENCE_OBSERVATION_GAPS` gate is always emitted. It is PASS only when no configured rule finds a gap; otherwise it is INCONCLUSIVE. Dependent recovery proofs are INCONCLUSIVE unless a violation is already proven. Cadence inference uses the idle delay after the previous poll completes.

## 5. Data-integrity decision behaviour

Only required `INTEGRITY_PROOF` checks affect the data-integrity verdict, except that a proven integrity violation is never ignored.

| Condition | Data-integrity verdict |
|---|---|
| Any `INTEGRITY_PROOF` check has `VIOLATION_PROVEN` | `DATA_INTEGRITY_FAILURE` |
| No required integrity-proof check is supplied | `NOT_ASSESSED` |
| No proven violation; a required integrity check has `ERROR` | `VALIDATION_ERROR` |
| No proven violation or required error; a required integrity check is `INCONCLUSIVE` or `NOT_RUN` | `INCONCLUSIVE` |
| All required integrity checks pass | `DATA_INTEGRITY_VALIDATED` |

A proven integrity violation takes precedence over execution errors and incomplete checks. Unknown producer outcomes remain inconclusive. A missing record with an `UNKNOWN` producer outcome is not proof of acknowledged-write loss. A missing record with a complete, matching `ACKNOWLEDGED` producer outcome is a proven integrity violation.

## 6. Optional checks

An optional advisory check that returns `WARN`, `ERROR`, `INCONCLUSIVE`, or `NOT_RUN` does not block a positive verdict by itself.

A proven violation from any proof check is not ignored only because that check is optional. A proven violation is a positive claim of a violated invariant and takes precedence.

## 7. Result contents

The current `VerdictResult` is serialized through the version 5 CLI report. It contains:

- recovery verdict;
- data-integrity verdict;
- required recovery and integrity check counts;
- proven recovery-failure check IDs;
- proven integrity-violation check IDs;
- error check IDs;
- inconclusive and not-run check IDs;
- limitations; and
- sorted check evaluations with exact evidence references.

This is the internal decision model used by the version 5 CLI report. The report schema defines the CLI output contract; it does not define a public service API.

## 8. RG-06 evidence semantics

RG-06 tests producer acknowledgement uncertainty. The required Product behaviour is:

| Producer outcome | Readback | Required result |
|---|---|---|
| `ACKNOWLEDGED` | Present once, matching payload and location | Check can pass |
| `ACKNOWLEDGED` | Missing, mismatched, or at a different location | `DATA_INTEGRITY_FAILURE` |
| `UNKNOWN` | Present | `INCONCLUSIVE`; existence is known but producer acknowledgement is not |
| `UNKNOWN` | Missing | `INCONCLUSIVE`; do not claim acknowledged-write loss |
| `NOT_ACKNOWLEDGED` | Missing | Does not count as an acknowledged write |
| `NOT_ACKNOWLEDGED` | Present | `DATA_INTEGRITY_FAILURE`; a definitive rejected send appears in complete readback |

A complete readback must cover the declared topic and run. Unknown outcomes must remain visible in evidence references and limitations. They must not be converted into acknowledgements or rejections.

## 9. Recovery observation semantics

A final healthy leader and ISR do not prove that RecoveryGuard observed a recovery transition. The metadata evaluator requires an observed transition before it returns `RECOVERY_VALIDATED`.

- A broker that disappears from the observed broker set and later returns is a transition.
- A partition leader change is a transition. The final leader-in-ISR check still validates the final state.
- A replica that leaves the ISR and later returns to it is a transition.
- A complete capture with no such transition returns `RECOVERY_NOT_OBSERVED`.
- An incomplete capture or failed evidence gate remains `INCONCLUSIVE`.

The transition proves only that metadata changed. It does not prove why the change occurred. A failure and recovery that both happen between observations cannot be reconstructed from the later healthy snapshot. The Product must report `RECOVERY_NOT_OBSERVED` and preserve this limitation.

## 10. Tests and change control

Tests must cover:

- decision precedence;
- separate recovery and data-integrity scopes;
- violation dominance;
- input-order invariance;
- optional advisory non-interference;
- unknown producer outcomes both present and missing in readback;
- mixed confirmed and unknown outcomes; and
- evidence traceability.

Verdict values, check semantics, evidence requirements, and rule precedence are controlled contracts. Changes require a reviewed pull request and explicit project-owner approval. The current implementation is at Product main commit [05760df](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a). Keep this document, `docs/validation-contract.md`, `docs/report-v5.schema.json`, code, and tests aligned. See [Final Experiment Report](final-report.md) for scenario scope and known limits.
