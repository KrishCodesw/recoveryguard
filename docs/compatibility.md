# RecoveryGuard Product / Lab compatibility

**Status:** Limited to the exact tested revisions and Lab profiles below. This is not a production support statement.  
**Review date:** 2026-12-17  
**Scope:** Level A research-prototype integration evidence.

## Pinned source revisions

| Component | Revision | Purpose |
|---|---|---|
| Product P13 integration candidate | [P13 completion PR](https://github.com/KrishCodesw/recoveryguard/pull/39) | Candidate source. Full P13 CI result is pending; do not treat this revision as accepted yet. |
| Product main | [3d4c9d7049f8d7403e4d3576fe600d26effdf85e](https://github.com/KrishCodesw/recoveryguard/commit/3d4c9d7049f8d7403e4d3576fe600d26effdf85e) | Product main baseline used to create the P13 candidate |
| Lab | [e1179c2add3d9a150f3493eca4a1eb29dd86e2c3](https://github.com/KrishCodesw/recoveryguard-lab/commit/e1179c2add3d9a150f3493eca4a1eb29dd86e2c3) | Exact Lab revision pinned by the P13 candidate workflow; includes RG-04 topology preservation |
| Current Lab main | [e1179c2add3d9a150f3493eca4a1eb29dd86e2c3](https://github.com/KrishCodesw/recoveryguard-lab/commit/e1179c2add3d9a150f3493eca4a1eb29dd86e2c3) | Current Lab main at this review |

The P13 workflow checks out the Lab at the full commit SHA. It does not use a moving branch or tag.

## Runtime and topologies tested

| Component | Tested value |
|---|---|
| Kafka | Apache Kafka 4.4.0 |
| JDK | Eclipse Temurin 17 |
| Product | Java 17, Maven |
| Lab ground-truth recorder | Java 17, Maven |
| RG-00, RG-01, RG-06, RG-08 | 3-node combined broker/controller KRaft Compose profile |
| RG-02, RG-04, RG-05 | 3 dedicated controller nodes and 6 broker-only nodes; RF=3, min ISR=2 |

This evidence does not establish compatibility with other Kafka versions or distributions, TLS/SASL profiles, Strimzi, Kubernetes, or customer topologies.

## Scenario coverage

| Scenario | Lab evidence | Product integration |
|---|---|---|
| RG-00 | 3 isolated repetitions passed; 30,000/30,000 confirmed writes preserved ([run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)) | Historical Product integration [run 47785940783](https://github.com/KrishCodesw/recoveryguard/actions/runs/47785940783). P13 current-code observer job was cancelled in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) at this review. |
| RG-01 | 3 isolated repetitions passed; 30,000/30,000 confirmed writes preserved ([run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)) | Product follower-outage evidence [run 47756013708](https://github.com/KrishCodesw/recoveryguard/actions/runs/47756013708). P13 current-code observer job was cancelled in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-02 | 3 isolated repetitions passed; 96,000/96,000 confirmed writes preserved ([run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)) | 3 separate Product evidence comparisons passed in [P13 run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-06 | 5 isolated repetitions passed; each unknown outcome remained visible ([run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)) | 5 Product evaluations passed in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475). P13 current-code observer job was cancelled in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-08 | 5 isolated repetitions passed; 75,000/75,000 confirmed writes preserved ([run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838)) | 5 Product comparisons passed in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604). P13 current-code observer job was cancelled in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-03 | BLOCKED: separate data and metadata storage plus a controlled volume failure are not available | Not tested |
| RG-04 | 3 isolated repetitions passed; evidence bundles retained ([Lab run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526)) | P13 candidate in [PR #39](https://github.com/KrishCodesw/recoveryguard/pull/39): live capture must detect a KRaft voter lag change and validate the independent Lab bundle. CI pending. |
| RG-05 | 3 isolated network-isolation repetitions passed; ELR candidate election and ledger verification passed ([Lab run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386)) | P13 candidate in [PR #39](https://github.com/KrishCodesw/recoveryguard/pull/39): live capture must detect leader and ISR changes and validate the independent Lab bundle. CI pending. |
| RG-07 | BLOCKED: independent physical or cloud failure domains are not available | Not tested |
| RG-09 | BLOCKED: transactional workload, coordinator fault, and independent `read_committed` verifier are not available | Not tested |

RG-04 and RG-05 are accepted Lab scenarios within their declared scopes. The P13 candidate adds live Product capture for both scenarios. Its CI result is pending. A Product integration pass requires the Product report to contain the required observed metadata transitions and a separate validated Lab record-evidence bundle. RG-02 evidence does not substitute for these tests.

## Negative evidence cases

Product tests reject malformed JSON, stale run IDs, incomplete evidence, mismatched cluster IDs, identical producer/readback source identities, and evidence topics outside the captured metadata scope. These tests support the input boundary. They do not prove that every external evidence source is authentic.

## Current integration runs

- P13 pinned Product/Lab workflow: [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). The RG-02 job passed three repetitions and retained artifacts. The RG-00/RG-01/RG-06/RG-08 observer job was cancelled; it is not a pass.
- Post-merge Product Observer integration on Product main: [run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581). The first attempt hit Maven Central HTTP 429. The retry was cancelled before the Observer step completed. The workflow retained [artifact 16777091198](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581/artifacts/16777091198), but it is not a successful integration result.
- Product Maven CI on merge commit: [run 49321002149](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149) — passed.
- Product KRaft quorum integration on merge commit: [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306) — passed.
- Product Security minimum on merge commit: [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947) — passed.

The P13 candidate workflow now runs RG-00, RG-01, RG-02, RG-04, RG-05, RG-06, and RG-08 against the pinned Lab revision. The complete run is pending. Do not mark any candidate scenario as Product-integrated until the workflow passes and its run link is recorded here. Compatibility claims must be updated only after the relevant workflow and its required evidence have passed. See [Final Experiment Report](final-report.md) for scenario scope and limits.
