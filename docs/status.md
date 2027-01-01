# RecoveryGuard status register

**Review date:** 2026-12-17  
**Product main:** [3d4c9d7049f8d7403e4d3576fe600d26effdf85e](https://github.com/KrishCodesw/recoveryguard/commit/3d4c9d7049f8d7403e4d3576fe600d26effdf85e)  
**P13 Product integration candidate:** [PR #42](https://github.com/KrishCodesw/recoveryguard/pull/42). Candidate Product head: [1dd30726fda65d34687d04be54f1083999d97a47](https://github.com/KrishCodesw/recoveryguard/commit/1dd30726fda65d34687d04be54f1083999d97a47).  
**P13 pinned Lab candidate:** [a19d86b30ee9042370962bec3a15d46a0eff55fd](https://github.com/KrishCodesw/recoveryguard-lab/commit/a19d86b30ee9042370962bec3a15d46a0eff55fd) from [Lab PR #29](https://github.com/KrishCodesw/recoveryguard-lab/pull/29). Its CI is still pending.  
**Current Lab main:** [e1179c2add3d9a150f3493eca4a1eb29dd86e2c3](https://github.com/KrishCodesw/recoveryguard-lab/commit/e1179c2add3d9a150f3493eca4a1eb29dd86e2c3)

This register lists every unchecked box in [Definition of Done](definition-of-done.md). IDs use the current source line number. A checked item must have an evidence link in the Definition of Done.

## P14 Level B local implementation status (branch `p14/level-b-foundation-b`)

The eight P14 Level B work packages (P14.1–P14.8) have local implementation, documentation, and unit-test evidence only. No CI run link, real secured Kafka profile run, real Kafka/Lab benchmark run, release candidate workflow run, or clean-environment install/upgrade/rollback exercise has been retained for these branches. Docker/Lab infrastructure was unavailable locally. Therefore **every Level B DoD checkbox remains unchecked** and the status register below remains open/blocked; local unit tests do not satisfy DoD items that require CI/integration/real-infrastructure evidence.

Contracts/designs delivered locally (not closing items without the evidence required above):

- P14.5: synthetic benchmark harness and `docs/performance.md`; real Kafka/Lab benchmark and published limits still required (L193–L202 open).
- P14.6: local CLI deployment model, `--metrics` telemetry, `docs/operations.md`, `docs/runbooks.md`; clean-environment install/upgrade/rollback and CI evidence still required (L258–L262 open).
- P14.7: expanded compatibility matrix, API boundary/versioning/release policy, SBOM/checksum/provenance scripts and workflows (not yet executed in CI); signed release and CI evidence still required (L263–L265, L304, L306, L307 open).
- P14.8: failure-domain contract, transaction evidence contract, source-level gap findings/tests, topology profiles, and blocker records; RG-03/RG-07/RG-09 remain **BLOCKED** (L137, L138, L139, L156, L316, L319, L320 open/blocked).

## Current disposition

**Level A is not signed off.**

The previous P13 run [49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) recorded three RG-02 comparisons, but its overall workflow was cancelled and it used an older Lab pin. Its RG-00, RG-01, RG-06, and RG-08 Product job was cancelled. The post-merge Observer run [49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581) was also cancelled before the Observer step completed. PR [#42](https://github.com/KrishCodesw/recoveryguard/pull/42) now tests all seven Level A scenarios against the Lab candidate in [PR #29](https://github.com/KrishCodesw/recoveryguard-lab/pull/29). The combined CI result is pending.

RG-04 and RG-05 have passed their prior three-run Lab acceptance gates. The revised RG-04 readiness fix is under test in Lab PR #29. Product integration is pending in P13 PR #42. No Product integration pass is claimed until the complete workflow succeeds. RG-05 is limited to controlled network isolation; it does not prove broker-process, host, or storage failure.

## Milestone allocation

| Milestone | Scope |
|---|---|
| P13 — Product/Lab integration | Integrate RG-00, RG-01, RG-02, RG-04, RG-05, RG-06, and RG-08 against the exact Lab candidate SHA. PR #42 is pending CI acceptance. |
| P14 — Level B | Advanced security, performance and scale, evidence lifecycle, compatibility, supply chain, deployment, operations, and external-infrastructure extensions. |
| P15 — Level A closeout | Close the remaining applicable research-prototype requirements after P13. |

P15 remains a Level A closeout milestone. Do not move an open Level A requirement to Level B to make the research prototype appear complete.

## Verified evidence

| Item | Evidence | Result |
|---|---|---|
| Product Maven CI | [run 49321002149](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149) | Passed on Product merge commit |
| KRaft quorum integration | [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306) | Passed on Product merge commit |
| Security minimum | [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947) | Passed on Product merge commit |
| RG-02 Product/Lab comparison | [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) | Three repetitions passed; evidence artifact retained |
| RG-00 Lab | [run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490) | Three repetitions passed |
| RG-01 Lab | [run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505) | Three repetitions passed |
| RG-02 Lab | [run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) | Three repetitions passed |
| RG-06 Lab | [run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412) | Five repetitions passed |
| RG-08 Lab | [run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838) | Five repetitions passed |
| RG-04 Lab | [run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526) | Three repetitions and evidence bundles passed |
| RG-05 Lab | [run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386) | Three repetitions and evidence bundles passed; network isolation only |

## Scenario blockers

| Scenario | Status | Reason |
|---|---|---|
| RG-03 | BLOCKED | Separate broker data and KRaft metadata storage plus a controlled volume failure are not available. |
| RG-04 | ACCEPTED (Lab) | Three isolated dedicated-controller repetitions passed in [run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526). Product integration not run. |
| RG-05 | ACCEPTED (Lab) | Three isolated network-isolation repetitions passed in [run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386). Product integration not run. |
| RG-07 | BLOCKED | Independent physical or cloud failure domains are not available. |
| RG-09 | BLOCKED | Transaction workload, coordinator fault, and independent `read_committed` verifier are not available. |

See [Final Experiment Report](final-report.md) for objective, topology, repetition count, result, evidence, and claim limits.

## Unchecked Definition of Done items

| Checklist ID | Requirement | Status | Reason | Owner | Closing milestone |
|---|---|---|---|---|---|
| DOD-L022 | Product observation and verdict evaluation work for the evidence sources that the product claims to support. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L079 | Approved objective and failure model. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L080 | Explicit topology and preconditions. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L081 | Unique run manifest and deterministic setup. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L082 | Fault injection with a bounded timeout and safe cleanup. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L083 | Independent ground-truth evidence. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L084 | Product evidence collection and evaluation, where the scenario requires it. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L085 | Expected pass, failure, and inconclusive outcomes. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L086 | Preserved logs, reports, and evidence bundle. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L087 | No weakened assertion or simulated result presented as a real infrastructure result. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L104 | Deterministic scenarios have at least three clean successful repetitions. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L105 | Timing-sensitive scenarios have at least five clean successful repetitions after a dry run. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L106 | Repetitions use unique topics and run IDs. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L107 | A failed or contaminated run is retained and labelled. It is not counted as a successful repetition. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L108 | A run is not accepted only because the script exited with code zero. Its evidence must satisfy the scenario assertions. | OPEN | The linked workflow or acceptance evidence is not complete. An in-progress, cancelled, or timed-out run is not a pass. | Krish Jain | P15 — Level A closeout |
| DOD-L109 | Repetition counts apply to each declared topology/configuration where the result is claimed. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L130 | Replica reassignment state and progress. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L131 | Replica lag or catch-up progress. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L132 | Offline log directories and log-directory replica state. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L137 | Map rack labels to verified independent failure domains for an availability-zone claim. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L138 | Observation gaps, stale intervals, and source-level collection failures outside the tested RG-08 path. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L139 | Transaction coordinator and transaction-state evidence required by RG-09. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L156 | Provide separate profiles or documented infrastructure for six-broker reassignment, dedicated controllers, and separate storage. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L173 | Local plaintext listeners bind only to local or isolated test networks. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L174 | The Lab is never used with production data. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L181 | TLS and supported SASL modes are tested against a real secured Kafka profile. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L182 | Least-privilege Kafka ACLs are documented and tested for every Admin API operation. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L183 | Secret injection and rotation are documented and tested. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L184 | Evidence at rest is protected using an approved encryption model. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L185 | Evidence export and deletion controls are implemented. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L186 | Access to investigations and reports is authenticated and authorized. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L187 | Audit events cover access, export, deletion, and configuration changes. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L188 | Threat model covers malicious evidence, compromised credentials, tampered storage, and denial-of-service inputs. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L189 | Vulnerability reporting and dependency update policy are defined. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L193 | Measure Observer CPU, memory, network, and Kafka Admin API request load. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L194 | Measure the impact of polling interval and partition count. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L195 | Test large topic and partition counts. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L196 | Test large broker counts and metadata responses. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L197 | Test long investigations and database growth. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L198 | Test concurrent investigations and define supported concurrency. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L199 | Define practical limits for capture duration, observations, partitions, and evidence size. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L200 | Measure Lab workload throughput, producer latency percentiles, broker resource use, replication lag, and recovery time. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L201 | Define a repeatable benchmark host and workload profile. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L202 | Publish measured limits. Do not claim scale or high throughput without results. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L207 | Define migration and rollback behaviour. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L208 | Define database locking and concurrent-writer behaviour. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L209 | Define retention, cleanup, and disk-full behaviour. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L210 | Define export format and integrity verification after export. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L211 | Define backup and restore procedures. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L212 | Test recovery from interrupted writes and corrupted evidence. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L226 | Define backward compatibility and schema migration policy. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L232 | Shell scripts pass syntax checks and lint checks. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L235 | All required scenario workflows pass. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L254 | Provide sample reports and evidence bundles. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L258 | Define the supported deployment model. The current product is a local Java CLI, not a distributed Agent platform. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L259 | Provide a container image only after the runtime and security model are defined. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L260 | Define installation, upgrade, rollback, and uninstall procedures. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L261 | Define health checks, logs, metrics, and alerting. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L262 | Define backup, restore, retention, and incident response. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L263 | Define supported Kafka distributions, broker versions, authentication modes, and topologies. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L264 | Publish a version, changelog, license, SBOM, and release artifacts. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L265 | Publish known limitations and support policy. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L270 | Lab architecture matches the actual Compose and external profiles. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L271 | Scenario specification matches the current scripts and workflows. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L276 | No document describes a simulation as a real failure-domain test. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L278 | Contribution guidance matches the active project-owner workflow. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P15 — Level A closeout |
| DOD-L300 | P13 RG-00, RG-01, RG-06, and RG-08 Product integration job was cancelled. | OPEN | Cancellation is not a pass. A successful current-code integration run is required. | Krish Jain | P15 — Level A closeout |
| DOD-L301 | Post-merge Observer integration on Product main did not complete. [Run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581) was retried after the first attempt received HTTP 429 from Maven Central. The Observer step was cancelled before completion. Evidence upload succeeded and retained [artifact 16777091198](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581/artifacts/16777091198); this artifact is not a scenario pass. | OPEN | The linked workflow or acceptance evidence is not complete. An in-progress, cancelled, or timed-out run is not a pass. | Krish Jain | P15 — Level A closeout |
| DOD-L304 | A stable public service API is not defined. The version 5 JSON report is a CLI contract, not a public API. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L306 | Detailed compatibility is limited to the exact Kafka 4.4.0, JDK 17, and Docker Compose profiles in [docs/compatibility.md](compatibility.md). | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L307 | Level B security, deployment, support, and operating controls remain open. | OPEN | Evidence for this requirement is not complete in the current Definition of Done. Add a direct test, review, or approved disposition link before closure. | Krish Jain | P14 — Level B |
| DOD-L316 | RG-03 is BLOCKED: separate broker data and KRaft metadata storage and a controlled volume failure are not available. | BLOCKED | External infrastructure or test system is not available. This blocker is recorded; it is not a passed scenario. | Krish Jain | P14 — Level B |
| DOD-L319 | RG-07 is BLOCKED: separate physical or cloud failure domains are not available. | BLOCKED | External infrastructure or test system is not available. This blocker is recorded; it is not a passed scenario. | Krish Jain | P14 — Level B |
| DOD-L320 | RG-09 is BLOCKED: transactional workload, coordinator failure procedure, and independent `read_committed` verifier are not available. | BLOCKED | External infrastructure or test system is not available. This blocker is recorded; it is not a passed scenario. | Krish Jain | P14 — Level B |
