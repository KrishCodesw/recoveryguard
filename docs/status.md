# RecoveryGuard status register

**Review date:** 2027-01-01
**Product main:** [97622afc0bd5adcd4d5d4878c2e619167c95b514](https://github.com/KrishCodesw/recoveryguard/commit/97622afc0bd5adcd4d5d4878c2e619167c95b514) (after merging PRs #43, #44, and #45)
**P13 workflow pinned Lab revision:** [a19d86b30ee9042370962bec3a15d46a0eff55fd](https://github.com/KrishCodesw/recoveryguard-lab/commit/a19d86b30ee9042370962bec3a15d46a0eff55fd)
**Current recorded Lab main:** see [compatibility.md](compatibility.md).

This register lists every unchecked box in [Definition of Done](definition-of-done.md). IDs use the current source line number. A checked item must have an evidence link in the Definition of Done.

## P14 merged implementation evidence

PRs #43 (`603825a`, P14 plan), #44 (`eb4fc39`, A-side Level B implementation), and #45 (`97622af`, B-side Level B implementation) are merged. Main-branch CI evidence on exact head `97622af` closes only the checklist items backed by merged code, documentation/tests, and retained CI evidence:

- Closed in this update: L138, L184–L189, L207–L212, L226, L258–L259, L261–L263, L265, and L304.
- Evidence: [Maven CI run 53103593479](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479) (259 tests, 0 failures/errors/skipped; shaded JAR and `--help` smoke), [Security minimum run 53103593760](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593760), [KRaft quorum integration run 53103593762](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593762), and [synthetic benchmark run 53103593409](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593409).
- The synthetic benchmark is explicitly not a real Kafka/Lab workload benchmark; L193–L202 remain open.
- The real secured Kafka profile has not been run; L181–L183 remain open.
- Clean-environment installation/upgrade/rollback validation, release workflow execution/signing, and published release artifacts are not retained; L260 and L264 remain open.
- RG-03, RG-07, and RG-09 remain BLOCKED; L137, L139, L156, L316, L319, and L320 remain open/blocked as listed below.

## Current disposition

**Level A is not signed off.** The Lab repetition gates for RG-04 and RG-05 are closed, and RG-02/04/05 live Product/Lab jobs passed on the PR #45 head in [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132). However, the P13 RG-00/RG-01/RG-06/RG-08 Product integration job failed on the PR #44 and PR #45 heads ([run 53103089094](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089094), [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132)), the P13 complete seven-scenario gate was skipped in that run, and post-merge Observer integration on main failed in [run 53103593485](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593485) at the RG-00 failure-capture gap assertion (`MISSING_POLL`, `recoveryVerdict=INCONCLUSIVE`). Failed runs and retained artifacts are not passes.

**Level B is not complete and not production-approved.** Local lifecycle, security-control definition, deployment/support documentation, and evidence-contract items with direct test/doc evidence are now checked. Real secured Kafka integration, real performance/scale benchmarks, clean-environment operations validation, signed/published release artifacts, and external-infrastructure scenarios remain open or blocked.

## Verified evidence

| Item | Evidence | Result |
|---|---|---|
| Product Maven CI | [run 53103593479](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593479) | Passed on main `97622af`; 259 tests, 0 skipped; shaded JAR built and smoke-tested |
| KRaft quorum integration | [run 53103593762](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593762) | Passed on main `97622af`; evidence artifact retained |
| Security minimum | [run 53103593760](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593760) | Passed on main `97622af`; boundary, Gitleaks, OSV, SpotBugs |
| Synthetic metadata benchmark | [run 53103593409](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593409) | Passed on main `97622af`; small/medium artifacts retained; synthetic only, not real Kafka/Lab benchmark |
| P13 RG-02 Product/Lab comparison | [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132) | Passed on PR #45 head; artifact `p13-rg02-evidence-53103089132-1` retained |
| P13 RG-04/RG-05 live Product/Lab integration | [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132) | Passed on PR #45 head; artifact `p13-rg04-rg05-evidence-53103089132-1` retained |
| Historical RG-06 Product/Lab | [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) | Five evaluations passed |
| Historical RG-08 Product/Lab | [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604) | Five comparisons passed |
| RG-00 Lab | [run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490) | Three repetitions passed |
| RG-01 Lab | [run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505) | Three repetitions passed |
| RG-02 Lab | [run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) | Three repetitions passed |
| RG-06 Lab | [run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412) | Five repetitions passed |
| RG-08 Lab | [run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838) | Five repetitions passed |
| RG-04 Lab | [run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526) | Three repetitions and evidence bundles passed |
| RG-05 Lab | [run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386) | Three repetitions and evidence bundles passed; network isolation only |

## Failed or incomplete evidence (not passes)

| Item | Evidence | Result |
|---|---|---|
| P13 RG-00/RG-01/RG-06/RG-08 Product integration | [run 53103089094](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089094), [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132) | Failed on PR #44 and PR #45 heads; artifact `p13-observer-evidence-53103089132-1` retained, not a pass |
| Post-merge Observer integration | [run 53103593485](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593485) | Failed on main at RG-00 failure-capture gap assertion (`MISSING_POLL`); artifact retained, not a pass |
| P13 complete seven-scenario gate | [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132) | Skipped on PR #45 head; complete integration acceptance open |
| Real secured Kafka profile | none | Not run; L181–L183 open |
| Real Kafka/Lab performance benchmark | none (synthetic only) | Not run; L193–L202 open |
| Clean-environment install/upgrade/rollback | none | Not retained; L260 open |
| Release workflow/signing/published release | none | Not run/published; L264 open |

## Scenario blockers

| Scenario | Status | Reason |
|---|---|---|
| RG-03 | BLOCKED | Separate broker data and KRaft metadata storage plus a controlled volume failure are not available. |
| RG-04 | ACCEPTED (Lab) | Three isolated dedicated-controller repetitions passed in [run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526). Live Product/Lab integration passed on PR #45 head in [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132); post-merge main not run. |
| RG-05 | ACCEPTED (Lab) | Three isolated network-isolation repetitions passed in [run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386). Live Product/Lab integration passed on PR #45 head in [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132); post-merge main not run. |
| RG-07 | BLOCKED | Independent physical or cloud failure domains are not available. |
| RG-09 | BLOCKED | Transaction workload, coordinator fault, and independent `read_committed` verifier are not available. |

See [Final Experiment Report](final-report.md) for objective, topology, repetition count, result, evidence, and claim limits.

## Unchecked Definition of Done items

| Checklist ID | Requirement | Status | Reason | Owner | Closing milestone |
|---|---|---|---|---|---|
| DOD-L022 | Product observation and verdict evaluation work for the evidence sources that the product claims to support. | OPEN | Current-code Observer integration is failing and advanced real Kafka evidence (L130–L132) is not complete; not all claimed sources have retained end-to-end evidence. | Krish Jain | P15 — Level A closeout |
| DOD-L079 | Approved objective and failure model. | OPEN | Scenario-wide acceptance evidence is not complete across all applicable scenarios and Product integrations. | Krish Jain | P15 — Level A closeout |
| DOD-L080 | Explicit topology and preconditions. | OPEN | Scenario-wide acceptance evidence is not complete across all applicable scenarios and Product integrations. | Krish Jain | P15 — Level A closeout |
| DOD-L081 | Unique run manifest and deterministic setup. | OPEN | Scenario-wide acceptance evidence is not complete across all applicable scenarios and Product integrations. | Krish Jain | P15 — Level A closeout |
| DOD-L082 | Fault injection with a bounded timeout and safe cleanup. | OPEN | Scenario-wide acceptance evidence is not complete across all applicable scenarios and Product integrations. | Krish Jain | P15 — Level A closeout |
| DOD-L083 | Independent ground-truth evidence. | OPEN | Scenario-wide acceptance evidence is not complete across all applicable scenarios and Product integrations. | Krish Jain | P15 — Level A closeout |
| DOD-L084 | Product evidence collection and evaluation, where the scenario requires it. | OPEN | Current Product evidence collection/evaluation integration is not passing for RG-00/RG-01/RG-06/RG-08 on main; P13 job failed. | Krish Jain | P15 — Level A closeout |
| DOD-L085 | Expected pass, failure, and inconclusive outcomes. | OPEN | Scenario-wide acceptance evidence is not complete; expected outcomes must remain covered by current passing integration evidence. | Krish Jain | P15 — Level A closeout |
| DOD-L086 | Preserved logs, reports, and evidence bundle. | OPEN | Scenario-wide retained-evidence acceptance is not complete; current failed Observer/P13 runs are retained but not passes. | Krish Jain | P15 — Level A closeout |
| DOD-L087 | No weakened assertion or simulated result presented as a real infrastructure result. | OPEN | Scenario-wide no-simulation/no-weakened-assertion review is not complete; failure-domain simulation review remains open. | Krish Jain | P15 — Level A closeout |
| DOD-L104 | Deterministic scenarios have at least three clean successful repetitions. | OPEN | Deterministic three-run repetition gate is not established for every applicable Product-integrated scenario at current main; RG-00/01 current Product integration is failing. | Krish Jain | P15 — Level A closeout |
| DOD-L105 | Timing-sensitive scenarios have at least five clean successful repetitions after a dry run. | OPEN | Timing-sensitive five-run repetition gate is not established for every applicable scenario at current main; RG-06 current Product integration is failing. | Krish Jain | P15 — Level A closeout |
| DOD-L106 | Repetitions use unique topics and run IDs. | OPEN | Repetition-policy evidence is not complete for all applicable scenarios at current main. | Krish Jain | P15 — Level A closeout |
| DOD-L107 | A failed or contaminated run is retained and labelled. It is not counted as a successful repetition. | OPEN | Current failed/contaminated runs are retained, but full repetition-policy review across all scenarios is not complete. | Krish Jain | P15 — Level A closeout |
| DOD-L108 | A run is not accepted only because the script exited with code zero. Its evidence must satisfy the scenario assertions. | OPEN | Current P13/observer jobs fail; exiting zero is not treated as pass, and full assertion review across all scenarios remains open. | Krish Jain | P15 — Level A closeout |
| DOD-L109 | Repetition counts apply to each declared topology/configuration where the result is claimed. | OPEN | Repetition counts are not established per declared topology/configuration for all applicable scenarios at current main. | Krish Jain | P15 — Level A closeout |
| DOD-L130 | Replica reassignment state and progress. | OPEN | Collector, evidence model, and unit tests exist, but P14.1 requires real Kafka integration for this Admin API; no retained real-cluster evidence exists. | Krish Jain | P14 — Level B |
| DOD-L131 | Replica lag or catch-up progress. | OPEN | Log-directory offset-lag model and unit tests exist, but no retained real Kafka integration evidence for replica lag/catch-up progress. | Krish Jain | P14 — Level B |
| DOD-L132 | Offline log directories and log-directory replica state. | OPEN | Offline log-directory model and unit tests exist, but no retained real Kafka integration evidence for log-directory state. | Krish Jain | P14 — Level B |
| DOD-L137 | Map rack labels to verified independent failure domains for an availability-zone claim. The failure-domain contract is implemented in [FailureDomainMapping](../src/main/java/com/recoveryguard/evidence/FailureDomainMapping.java) and [FailureDomainAssessment](../src/main/java/com/recoveryguard/evidence/FailureDomainAssessment.java), but no real infrastructure mapping exists; RG-07 remains BLOCKED. | BLOCKED | Failure-domain contract exists, but no real verified independent failure domains are available; RG-07 remains BLOCKED. | Krish Jain | P14 — Level B |
| DOD-L139 | Transaction coordinator and transaction-state evidence required by RG-09. The evidence contract is documented in [TransactionEvidenceContract](../src/main/java/com/recoveryguard/evidence/TransactionEvidenceContract.java) and [blockers](blockers.md), but the Observer does not collect this evidence and the transactional workload/verifier is unavailable; RG-09 remains BLOCKED. | BLOCKED | Transaction evidence contract exists, but the Observer does not collect transaction state and the transactional workload/coordinator-fault/independent verifier is unavailable; RG-09 remains BLOCKED. | Krish Jain | P14 — Level B |
| DOD-L156 | Provide separate profiles or documented infrastructure for six-broker reassignment, dedicated controllers, and separate storage. | OPEN | Six-broker reassignment and dedicated-controller profiles exist in Lab; the separate-storage profile and controlled volume failure are unavailable and blocked under RG-03. | Krish Jain | P14 — Level B |
| DOD-L173 | Local plaintext listeners bind only to local or isolated test networks. | OPEN | No direct P14 evidence link or current review verifies the Lab plaintext listener bind boundary across profiles. | Krish Jain | P15 — Level A closeout |
| DOD-L174 | The Lab is never used with production data. | OPEN | No direct P14 evidence link or current review verifies the production-data exclusion across Lab operations. | Krish Jain | P15 — Level A closeout |
| DOD-L181 | TLS and supported SASL modes are tested against a real secured Kafka profile. Client-property validation and secret indirection are unit-tested, but the real secured Kafka profile has not been run; see [kafka security](kafka-security.md). | OPEN | Configuration validation and secret-indirection unit tests exist, but no real secured Kafka profile integration run (TLS/SASL) is retained. | Krish Jain | P14 — Level B |
| DOD-L182 | Least-privilege Kafka ACLs are documented and tested for every Admin API operation. The ACL matrix is documented in [kafka security](kafka-security.md#4-least-privilege-admin-api-permission-matrix); real secured-cluster ACL verification is pending. | OPEN | Least-privilege Admin API ACL matrix is documented, but real secured-cluster ACL permission/denial tests have not been run. | Krish Jain | P14 — Level B |
| DOD-L183 | Secret injection and rotation are documented and tested. Documentation and configuration unit tests exist in [kafka security](kafka-security.md#2-secret-injection), but real credential-rotation testing against a secured broker has not been run. | OPEN | Secret injection/rotation docs and unit tests exist, but real credential rotation against a secured broker has not been run. | Krish Jain | P14 — Level B |
| DOD-L193 | Measure Observer CPU, memory, network, and Kafka Admin API request load. | OPEN | Synthetic benchmark measures in-process metrics only; real Kafka Admin API request load, network, CPU, and memory measurements are not retained. | Krish Jain | P14 — Level B |
| DOD-L194 | Measure the impact of polling interval and partition count. | OPEN | Synthetic harness is not a real Kafka poll-interval and partition-count measurement; no retained real benchmark exists. | Krish Jain | P14 — Level B |
| DOD-L195 | Test large topic and partition counts. | OPEN | Synthetic small/medium profiles are not real large topic/partition tests; stress profile was not retained and no real Kafka test exists. | Krish Jain | P14 — Level B |
| DOD-L196 | Test large broker counts and metadata responses. | OPEN | No real large broker-count or metadata-response test is retained; synthetic fixture is not a real Kafka measurement. | Krish Jain | P14 — Level B |
| DOD-L197 | Test long investigations and database growth. | OPEN | No real long-investigation/database-growth measurement is retained; synthetic harness is not a Lab/Kafka benchmark. | Krish Jain | P14 — Level B |
| DOD-L198 | Test concurrent investigations and define supported concurrency. | OPEN | Synthetic in-JVM concurrency only; no real concurrent investigation test or evidence-based supported concurrency limit is published. | Krish Jain | P14 — Level B |
| DOD-L199 | Define practical limits for capture duration, observations, partitions, and evidence size. | OPEN | Only configured input bounds are documented; practical measured limits for capture duration, observations, partitions, and evidence size are not published. | Krish Jain | P14 — Level B |
| DOD-L200 | Measure Lab workload throughput, producer latency percentiles, broker resource use, replication lag, and recovery time. | OPEN | No Lab workload throughput, producer latency percentiles, broker resource, replication lag, or recovery-time benchmark measurement is retained. | Krish Jain | P14 — Level B |
| DOD-L201 | Define a repeatable benchmark host and workload profile. | OPEN | A benchmark contract and profiles are documented, but no repeatable real benchmark host/workload run is retained. | Krish Jain | P14 — Level B |
| DOD-L202 | Publish measured limits. Do not claim scale or high throughput without results. | OPEN | No measured limits report is published; synthetic results explicitly do not support scale or throughput claims. | Krish Jain | P14 — Level B |
| DOD-L232 | Shell scripts pass syntax checks and lint checks. | OPEN | No retained ShellCheck/lint run across Product shell scripts; integration workflows only run selected bash -n checks. | Krish Jain | P15 — Level A closeout |
| DOD-L235 | All required scenario workflows pass. | OPEN | Required scenario workflows have not all passed: Observer integration failed on main (run 53103593485) and P13 RG-00/01/06/08 job failed. | Krish Jain | P15 — Level A closeout |
| DOD-L254 | Provide sample reports and evidence bundles. | OPEN | Only a placeholder sample client configuration exists; no sample report or evidence bundle is provided. | Krish Jain | P15 — Level A closeout |
| DOD-L260 | Define installation, upgrade, rollback, and uninstall procedures. Procedures are defined in [operations runbooks](runbooks.md), but the clean-environment installation/upgrade/rollback exercise required by the P14 plan has not been retained in CI or a production-like environment. | OPEN | Runbooks define procedures, but the clean-environment install/upgrade/rollback exercise is not retained in CI or a production-like environment. | Krish Jain | P14 — Level B |
| DOD-L264 | Publish a version, changelog, license, SBOM, and release artifacts. Version, changelog, licence, SBOM/release tooling, and policy exist in [release policy](release-policy.md), [CHANGELOG](../CHANGELOG.md), and [LICENSE](../LICENSE), but no release workflow run, signed artifact, or published release exists; release workflow execution and signing remain pending. | OPEN | Changelog, license, SBOM/release scripts, and policy exist, but the release workflow has not run and no signed or published release artifact exists. | Krish Jain | P14 — Level B |
| DOD-L270 | Lab architecture matches the actual Compose and external profiles. | OPEN | Lab architecture was not re-verified against current Compose/external profiles in P14; the Lab repository was not changed. | Krish Jain | P15 — Level A closeout |
| DOD-L271 | Scenario specification matches the current scripts and workflows. | OPEN | Scenario specification was not re-verified against current Lab scripts/workflows in P14. | Krish Jain | P15 — Level A closeout |
| DOD-L276 | No document describes a simulation as a real failure-domain test. | OPEN | No complete cross-document review proves no simulation is presented as a real failure-domain test; failure-domain claims remain open under RG-07. | Krish Jain | P15 — Level A closeout |
| DOD-L278 | Contribution guidance matches the active project-owner workflow. | OPEN | Contribution guidance exists, but it has not been reviewed/approved as matching the active project-owner workflow in P14. | Krish Jain | P15 — Level A closeout |
| DOD-L301 | P13 RG-00, RG-01, RG-06, and RG-08 Product integration job failed on the PR #44 and PR #45 heads in [run 53103089094](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089094) and [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132). The run retained artifact `p13-observer-evidence-53103089132-1`, but the job failure is not a pass. | OPEN | P13 RG-00/RG-01/RG-06/RG-08 Product integration job failed on PR #44 and PR #45 heads; retained artifact is not a pass. | Krish Jain | P15 — Level A closeout |
| DOD-L302 | Post-merge Observer integration on Product main failed in [run 53103593485](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103593485). The RG-00 failure capture failed the required gap assertion because `MISSING_POLL` was reported when poll starts exceeded cadence; the report recorded `recoveryVerdict=INCONCLUSIVE`. Artifact `observer-integration-evidence-53103593485-1` was retained; the artifact is not a scenario pass. | OPEN | Post-merge Observer integration on main failed at the RG-00 failure-capture gap assertion (MISSING_POLL); retained artifact is not a pass. | Krish Jain | P15 — Level A closeout |
| DOD-L303 | P13 complete seven-scenario integration gate was skipped in the PR #45 run; complete integration acceptance remains open. See [run 53103089132](https://github.com/KrishCodesw/recoveryguard/actions/runs/53103089132). | OPEN | P13 complete seven-scenario integration gate was skipped on the PR #45 run; complete integration acceptance remains open. | Krish Jain | P15 — Level A closeout |
| DOD-L306 | Detailed compatibility remains limited to the exact tested Kafka 4.4.0, JDK 17, and Docker Compose profiles in [docs/compatibility.md](compatibility.md). The expanded matrix records all other combinations as compatible-but-untested, unsupported, or BLOCKED. | OPEN | Compatibility claims remain limited to exact tested Kafka 4.4.0/JDK 17/Lab profiles; expanded matrix records remaining combinations as untested/unsupported/BLOCKED. | Krish Jain | P14 — Level B |
| DOD-L307 | Level B security, deployment, support, and operating controls remain open: real secured Kafka integration (L181–L183), real performance/scale benchmarks (L193–L202), clean-environment operations validation (L260), and published/signed release artifacts (L264) are not retained, and RG-03/RG-07/RG-09 remain BLOCKED. | OPEN | Level B controls remain open: secured Kafka profiles (L181–L183), real benchmarks (L193–L202), clean-environment operations (L260), release artifacts (L264), and RG-03/RG-07/RG-09 blockers. | Krish Jain | P14 — Level B |
| DOD-L316 | RG-03 is BLOCKED: separate broker data and KRaft metadata storage and a controlled volume failure are not available. | BLOCKED | External infrastructure is unavailable: separate broker data/KRaft metadata storage and controlled volume failure are required. Recorded in docs/blockers.md. | Krish Jain | P14 — Level B |
| DOD-L319 | RG-07 is BLOCKED: separate physical or cloud failure domains are not available. | BLOCKED | External infrastructure is unavailable: real independent physical/cloud failure domains and authoritative rack mapping are required. Recorded in docs/blockers.md. | Krish Jain | P14 — Level B |
| DOD-L320 | RG-09 is BLOCKED: transactional workload, coordinator failure procedure, and independent `read_committed` verifier are not available. | BLOCKED | External workload/test system is unavailable: transactional workload, coordinator fault procedure, and independent read_committed verifier are required. Recorded in docs/blockers.md. | Krish Jain | P14 — Level B |
