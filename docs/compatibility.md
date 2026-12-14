# RecoveryGuard Product / Lab compatibility

**Status:** Limited to the exact tested revisions and Lab profiles below. This is not a production support statement.  
**Review date:** 2026-12-14  
**Scope:** Level A research-prototype integration evidence.

## Pinned source revisions

| Component | Revision | Purpose |
|---|---|---|
| Product P13 integration head | [2b234e724a4caadcf9fbf9970f5b5fd10c317717](https://github.com/KrishCodesw/recoveryguard/commit/2b234e724a4caadcf9fbf9970f5b5fd10c317717) | Product source checked out by P13 run [49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) |
| Product main after P13 merge | [05760dfdc1fca1d305073fe0de7718cb6107f09a](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a) | Current merged Product baseline |
| Lab | [599116fe715903177d48cbbea8a6e62d34bf9e09](https://github.com/KrishCodesw/recoveryguard-lab/commit/599116fe715903177d48cbbea8a6e62d34bf9e09) | Exact Lab revision pinned by the P13 workflow |

The P13 workflow checks out the Lab at the full commit SHA. It does not use a moving branch or tag.

## Runtime and topologies tested

| Component | Tested value |
|---|---|
| Kafka | Apache Kafka 4.4.0 |
| JDK | Eclipse Temurin 17 |
| Product | Java 17, Maven |
| Lab ground-truth recorder | Java 17, Maven |
| RG-00, RG-01, RG-06, RG-08 | 3-node combined broker/controller KRaft Compose profile |
| RG-02 | 3 dedicated controller nodes and 6 broker-only nodes; RF=3, min ISR=2 |

This evidence does not establish compatibility with other Kafka versions or distributions, TLS/SASL profiles, Strimzi, Kubernetes, or customer topologies.

## Scenario coverage

| Scenario | Lab evidence | Product integration |
|---|---|---|
| RG-00 | 3 isolated repetitions passed; 30,000/30,000 confirmed writes preserved ([run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)) | Historical Product integration [run 47785940783](https://github.com/KrishCodesw/recoveryguard/actions/runs/47785940783). P13 current-code observer job was still running in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) at this review. |
| RG-01 | 3 isolated repetitions passed; 30,000/30,000 confirmed writes preserved ([run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)) | Product follower-outage evidence [run 47756013708](https://github.com/KrishCodesw/recoveryguard/actions/runs/47756013708). P13 current-code observer job was still running in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-02 | 3 isolated repetitions passed; 96,000/96,000 confirmed writes preserved ([run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)) | 3 separate Product evidence comparisons passed in [P13 run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-06 | 5 isolated repetitions passed; each unknown outcome remained visible ([run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)) | 5 Product evaluations passed in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475). P13 current-code observer job was still running in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-08 | 5 isolated repetitions passed; 75,000/75,000 confirmed writes preserved ([run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838)) | 5 Product comparisons passed in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604). P13 current-code observer job was still running in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). |
| RG-03 | BLOCKED: separate data and metadata storage plus a controlled volume failure are not available | Not tested |
| RG-04 | OPEN: dedicated-controller runner and three-run workflow exist; no accepted three-run result is recorded | Not tested |
| RG-05 | OPEN: ELR preflight passed; corrected three-run election result is pending | Not tested |
| RG-07 | BLOCKED: independent physical or cloud failure domains are not available | Not tested |
| RG-09 | BLOCKED: transactional workload, coordinator fault, and independent `read_committed` verifier are not available | Not tested |

RG-04 implementation and RG-05 preflight do not count as accepted scenario runs. RG-02 acceptance does not substitute for RG-04 or RG-05.

## Negative evidence cases

Product tests reject malformed JSON, stale run IDs, incomplete evidence, mismatched cluster IDs, identical producer/readback source identities, and evidence topics outside the captured metadata scope. These tests support the input boundary. They do not prove that every external evidence source is authentic.

## Current integration runs

- P13 pinned Product/Lab workflow: [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). The RG-02 job passed three repetitions and retained artifacts. The RG-00/RG-01/RG-06/RG-08 observer job was still running at this review.
- Post-merge Product Observer integration on Product main: [run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581). The first attempt hit Maven Central HTTP 429. The retry was cancelled before the Observer step completed. The workflow retained [artifact 16777091198](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581/artifacts/16777091198), but it is not a successful integration result.
- Product Maven CI on merge commit: [run 49321002149](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149) — passed.
- Product KRaft quorum integration on merge commit: [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306) — passed.
- Product Security minimum on merge commit: [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947) — passed.

Compatibility claims must be updated only after the relevant workflow and its required evidence have passed. See [Final Experiment Report](final-report.md) for scenario scope and limits.
