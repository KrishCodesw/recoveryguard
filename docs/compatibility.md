# RecoveryGuard Product / Lab compatibility

**Status:** P13 integration pending; this document is not a production-support statement.  
**Scope:** Level A research-prototype scenarios with accepted Lab evidence.

## Pinned source revisions

| Component | Exact revision | Source |
|---|---|---|
| Product | Recorded by the successful P13 run; see run summary below | [Product repository](https://github.com/KrishCodesw/recoveryguard) |
| Lab | `8252271b8177c098c668d321d07670cee72cc301` | [Pinned Lab commit](https://github.com/KrishCodesw/recoveryguard-lab/commit/8252271b8177c098c668d321d07670cee72cc301) |

The P13 workflow checks out Lab by this full commit SHA, never by a moving branch or tag.

## Runtime compatibility

| Component | Exact value |
|---|---|
| Kafka | Apache Kafka `4.4.0` (Lab Compose images) |
| JDK | Eclipse Temurin `17` |
| Product | Java 17, Maven |
| Lab ground-truth recorder | Java 17, Maven |

## Scenario coverage

Only scenarios with accepted Lab evidence are included in this matrix.

| Scenario | Lab acceptance | Product integration |
|---|---|---|
| RG-00 | Three isolated repetitions passed | Product observes leader failure and recovery |
| RG-01 | Three isolated repetitions passed | Product observes follower outage/recovery and evaluates independent record evidence |
| RG-02 | Three isolated repetitions passed; 96,000/96,000 confirmed writes preserved | P13 six-broker Lab/Product evidence integration |
| RG-04 | Not accepted; three-run CI acceptance pending | Excluded until Lab acceptance passes |
| RG-05 | Not accepted; corrected three-run ELR recovery acceptance pending | Excluded until Lab acceptance passes |
| RG-06 | Five isolated repetitions passed | Product evaluates five unknown-outcome bundles as INCONCLUSIVE |
| RG-08 | Five isolated repetitions passed | Product compares Lab high-frequency transitions with sparse Product snapshots |

RG-04 implementation and RG-05 feasibility/preflight do not constitute accepted scenario runs. They are excluded from the compatibility claim until their required repetitions pass.

## Evidence integrity and negative cases

The P13 workflow preserves Product reports, Lab manifests, verifier reports, independent evidence bundles, and logs with an `always()` artifact-upload step. A missing artifact or incomplete required evidence fails the workflow.

Negative tests reject malformed JSON, stale run IDs, incomplete evidence, mismatched cluster IDs, mismatched producer/readback source identities, and evidence topics outside the captured metadata scope. These cases must never produce a positive integrity verdict.

## Passing integration evidence

- Product commit: recorded in the passing P13 workflow run
- Full integration workflow: pending successful execution
- Passing run URL: pending successful execution

P13 is not complete until this section records the exact Product commit and a successful full integration run URL.
