# RecoveryGuard final experiment report

**Review date:** 2026-12-16  
**Product main:** [3a36eb3f6e7b9bd5ce5f94f837952bbf3a59a362](https://github.com/KrishCodesw/recoveryguard/commit/3a36eb3f6e7b9bd5ce5f94f837952bbf3a59a362)  
**P13 Product test head:** [2b234e724a4caadcf9fbf9970f5b5fd10c317717](https://github.com/KrishCodesw/recoveryguard/commit/2b234e724a4caadcf9fbf9970f5b5fd10c317717)  
**Pinned Lab:** [599116fe715903177d48cbbea8a6e62d34bf9e09](https://github.com/KrishCodesw/recoveryguard-lab/commit/599116fe715903177d48cbbea8a6e62d34bf9e09)  
**Current Lab main:** [7eb5d054315ba1b1f4f7e21fac409a9c640df73d](https://github.com/KrishCodesw/recoveryguard-lab/commit/7eb5d054315ba1b1f4f7e21fac409a9c640df73d)  
**Runtime tested:** Apache Kafka 4.4.0, Eclipse Temurin JDK 17, Maven, Docker Compose, KRaft.

This report separates Lab acceptance from Product integration. A Lab pass does not prove a Product check passed. A Product check does not prove an untested Kafka deployment is supported.

## Result summary

| Scenario | Lab result | Product result | Final status |
|---|---|---|---|
| RG-00 | 3 Lab repetitions passed | Current P13 Product integration job was cancelled | Lab accepted; current Product integration open |
| RG-01 | 3 Lab repetitions passed | Current P13 Product integration job was cancelled | Lab accepted; current Product integration open |
| RG-02 | 3 repetitions passed | P13 runs 3 Lab/Product evidence comparisons | Accepted for record-integrity comparison; recovery verdict remains evidence-dependent |
| RG-03 | No accepted run | No Product test | BLOCKED |
| RG-04 | 3 isolated repetitions passed; evidence bundles verified and retained ([run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526)) | No Product integration | ACCEPTED (Lab) |
| RG-05 | 3 isolated network-isolation repetitions passed; ELR election and independent ledger checks passed ([run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386)) | No Product integration | ACCEPTED (Lab; network isolation only) |
| RG-06 | 5 Lab repetitions passed | Current P13 Product integration job was cancelled | Lab accepted; current Product integration open |
| RG-07 | No accepted run | No Product test | BLOCKED |
| RG-08 | 5 Lab repetitions passed | Current P13 Product integration job was cancelled | Lab accepted; current Product integration open |
| RG-09 | No accepted run | No Product test | BLOCKED |

The P13 workflow is [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). It checks out Product at test head `2b234e724a4caadcf9fbf9970f5b5fd10c317717` and Lab at the pinned commit above. The RG-02 job passed its three repetitions and preserved the Product and Lab evidence in [artifact 16757653310](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048).

The P13 observer job tests RG-00, RG-01, RG-06 and RG-08. It is **cancelled**, not passed, in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). The retained observer evidence is in [artifact 16767946153](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048). The post-merge three-broker Observer check is [run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581). Its retry was cancelled before the Observer step completed. Evidence upload did complete and retained [artifact 16777091198](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581/artifacts/16777091198). This artifact does not prove the scenario assertions passed.

## RG-00 — Abrupt partition-leader failure

**Objective:** Stop the active partition leader. Observe a replacement leader and ISR recovery. Check confirmed writes with the independent Lab ledger.

**Topology:** Three Kafka 4.4.0 broker/controller nodes in one KRaft Compose cluster. The scenario uses a unique topic with replication factor 3.

**Repetitions:** Lab: 3 isolated runs, 10,000 records per run. Historical Product integration passed. The current P13 pinned observer job was cancelled; it is not an accepted current-code result.

**Result:** Lab preserved 30,000 of 30,000 confirmed writes. It reported no missing confirmed writes, payload mismatches, location mismatches, duplicate IDs, or unknown outcomes. The P13 Product assertion requires a completed capture, a detected leader change, and a recovery verdict of `RECOVERY_VALIDATED`. The Product also evaluates the separate Lab record bundle in a second capture.

**Evidence:**
- [Lab run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)
- [P13 Product/Lab integration run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048)
- [Pinned Lab source](https://github.com/KrishCodesw/recoveryguard-lab/commit/599116fe715903177d48cbbea8a6e62d34bf9e09)

**What this proves:** The tested Lab profile can recover from the controlled leader stop and preserve the Lab-confirmed writes. The Product can observe the tested leader transition and evaluate the supplied record evidence separately.

**What this does not prove:** It does not prove storage replacement, ELR election, physical failure-domain recovery, transaction recovery, or compatibility with other Kafka versions and topologies. The separate record-evidence capture does not make Product a Kafka record reader.

## RG-01 — Follower outage during sustained writes

**Objective:** Stop a follower while writes continue. Observe ISR reduction, follower return, ISR recovery, and independent record evidence.

**Topology:** Three Kafka 4.4.0 broker/controller nodes in one KRaft Compose cluster. The test stops a follower that is not the partition leader or active KRaft controller. The topic uses replication factor 3 and minimum ISR 2.

**Repetitions:** Lab: 3 isolated runs, 10,000 records per run. Historical Product integration passed. The current P13 pinned observer job was cancelled; it is not an accepted current-code result.

**Result:** Lab preserved 30,000 of 30,000 confirmed writes. All three verifier results passed. Product must observe broker unavailable/available signals and ISR change, then report `RECOVERY_VALIDATED` for the metadata observation. Product evaluates the independent record bundle in a separate capture. The Lab CI workload is 10,000 records; it is not a high-throughput benchmark.

**Evidence:**
- [Lab run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)
- [Historical Product/Lab run 47756013708](https://github.com/KrishCodesw/recoveryguard/actions/runs/47756013708)
- [P13 Product/Lab integration run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048)

**What this proves:** The tested follower outage and catch-up preserve the recorded confirmed writes. Product can detect the tested metadata changes and evaluate the separate record bundle.

**What this does not prove:** It does not prove the host-specific high-load target, replication-lag percentiles, disk or network capacity, or performance on other hosts. It does not prove storage replacement or AZ recovery.

## RG-02 — Throttled reassignment and second broker failure

**Objective:** Run replica reassignment under a declared replication throttle. Stop a second broker while reassignment is active. Verify final placement and confirmed writes.

**Topology:** Kafka 4.4.0 with three dedicated controller-only nodes and six broker-only nodes. The Lab uses six partitions, replication factor 3, minimum ISR 2, and a declared throttle of 262,144 bytes/second.

**Repetitions:** Lab: 3 isolated repetitions, 32,000 records per run. Product: 3 separate Lab/Product evidence comparisons in the P13 RG-02 job.

**Result:** The Lab preserved 96,000 of 96,000 confirmed writes. All verifier checks passed. Final placement matched the recorded target, each partition returned to three replicas and three ISR members, and the workflow verified throttle cleanup. The P13 Product job passed its three evidence comparisons. Its assertion requires the report to validate data integrity and to keep the recovery verdict consistent with the CLI exit code. An exit code of 20 is accepted only with a completed report and `INCONCLUSIVE` recovery verdict; it is not a recovery success.

**Evidence:**
- [Lab run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)
- [Second Lab run 47628225997](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997)
- [P13 Product/Lab run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048)
- [RG-02 evidence artifact 16757653310](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048)

**What this proves:** The six-broker Lab profile passed the declared reassignment and second-broker-failure assertions. Product accepted the three independent evidence bundles and validated the declared record-integrity result.

**What this does not prove:** It does not prove that Product observed the transient reassignment or the broker failure. It does not prove per-replica byte lag or a separate throttle-stall subtest. A positive data-integrity verdict does not imply a positive recovery verdict.

## RG-03 — Broker log-directory failure and storage replacement

**Objective:** Cause a data-volume failure while keeping KRaft metadata storage separate. Replace or recover the affected storage and verify the recovered records.

**Topology:** Not available in the current Lab profile.

**Repetitions:** 0 accepted repetitions.

**Result:** **BLOCKED.** The current Compose profile does not provide the required isolated broker data and metadata storage fault domains. No disk or volume replacement result is available.

**Evidence:**
- [Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docs/stage-3.6-scenario-specification.md)
- [Lab architecture and storage profile](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/README.md)

**What this proves:** The project has identified the missing storage separation and the tests required to close it.

**What this does not prove:** It does not prove disk failure detection, log-directory recovery, volume replacement, or record preservation after storage loss.

## RG-04 — KRaft controller quorum loss

**Objective:** Stop two of three controller-only nodes while broker-only nodes remain healthy. Attempt a metadata mutation during the outage. Restore quorum and verify broker and record state. The accepted run keeps all six broker-only nodes healthy during the controller outage.

**Topology:** Kafka 4.4.0 dedicated-controller profile: three controller-only nodes and six broker-only nodes. Controller metadata volumes and broker log volumes use separate services.

**Repetitions:** Three isolated repetitions passed in [Lab run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526). The workflow verified all three evidence bundles and retained the run manifests, ledgers, reports, and logs.

**Result:** **ACCEPTED for the defined local dedicated-controller experiment.** Two of three controller voters were stopped while all six broker-only nodes remained healthy. The metadata mutation probe failed without quorum, then succeeded after a two-controller majority returned. All three repetitions passed and evidence was retained. This does not prove independent physical-host or availability-zone failure.

**Evidence:**
- [RG-04 Lab runner](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/scripts/rg-04-controller-quorum-loss.sh)
- [RG-04 workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/.github/workflows/rg04-controller-quorum-loss.yml)
- [Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docs/stage-3.6-scenario-specification.md)

**What this proves:** The tested local topology loses controller majority while the six brokers remain healthy. The metadata mutation fails without a majority. A metadata write succeeds after two controllers return. The independent ledger verifier confirms the required write evidence.

**What this does not prove:** It does not prove separate physical hosts, power domains, availability zones, or behaviour on a production deployment.

## RG-05 — ELR-aware leader recovery after multiple failures

**Objective:** Remove replicas in a controlled order. Record the actual ELR candidate. Restore that candidate and verify that Kafka elects it. Independently verify confirmed writes.

**Topology:** Kafka 4.4.0 with three dedicated controllers and six broker-only nodes. The runner uses network isolation and does not change `min.insync.replicas`.

**Repetitions:** 3 isolated network-isolation recovery repetitions passed in [run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386).

**Result:** **ACCEPTED for the defined network-isolation experiment.** The workflow proved actual ELR candidate eligibility, candidate election after ISR reached zero, replica recovery to ISR=3, and independent ledger verification in all three repetitions. The broker processes and their log volumes remained running. This does not prove broker-process failure, host failure, or storage failure.

**Evidence:**
- [ELR feasibility and current status](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/docs/rg-05-feasibility.md)
- [Failed first recovery attempt 48965581657](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48965581657)
- [Corrected RG-05 runner](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/scripts/rg-05-elr-aware-recovery.sh)
- [RG-05 three-run workflow](https://github.com/KrishCodesw/recoveryguard-lab/blob/7eb5d054315ba1b1f4f7e21fac409a9c640df73d/.github/workflows/rg05-elr-recovery.yml)

**What this proves:** Kafka 4.4.0 elected the observed ELR candidate after ISR reached zero. All replicas returned to ISR=3. The independent ledger verification passed in all three runs.

**What this does not prove:** It does not prove broker-process failure, host failure, storage failure, or availability-zone failure. The broker processes remained running. The experiment used network isolation.

## RG-06 — Producer acknowledgement uncertainty

**Objective:** Delay or lose the producer acknowledgement after the request reaches Kafka. Keep the producer result unknown unless the producer received a confirmed acknowledgement. Check that Product does not turn an unknown outcome into a data-loss or preservation claim.

**Topology:** Three Kafka 4.4.0 broker/controller nodes, one topic per run, and Toxiproxy on the producer response path.

**Repetitions:** Lab: 5 isolated repetitions. Historical Product integration passed five evaluations. The current P13 observer job was cancelled before these five Product evidence-bundle evaluations completed.

**Result:** Each Lab run had one confirmed write and one unknown producer outcome. All five confirmed writes were preserved. The verifier returned `INCONCLUSIVE` as expected. Product must return data-integrity `INCONCLUSIVE` for each bundle and keep the unknown outcome visible.

**Evidence:**
- [Lab run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)
- [Historical Product integration run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475)
- [P13 Product/Lab integration run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048)

**What this proves:** The tested fault can create an unknown producer outcome. Lab and Product classify the result as inconclusive when the producer did not confirm the acknowledgement.

**What this does not prove:** It does not prove exactly-once application semantics, a customer workload contract, or a confirmed write loss. It does not prove a Product Kafka record read; Product evaluates the external evidence bundle.

## RG-07 — Rack or availability-zone loss

**Objective:** Remove a real independent rack or availability zone. Verify placement, broker availability, and record integrity across that failure domain.

**Topology:** Not available. The current Lab runs on one host.

**Repetitions:** 0 accepted repetitions.

**Result:** **BLOCKED.** A local `broker.rack` label does not create an independent failure domain. The test requires separate VMs or Kubernetes workers in distinct physical or cloud zones, with a verified zone mapping and controlled isolation.

**Evidence:**
- [Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docs/stage-3.6-scenario-specification.md)
- [Product metadata evidence model](https://github.com/KrishCodesw/recoveryguard/blob/05760dfdc1fca1d305073fe0de7718cb6107f09a/docs/recovery-evidence.md)

**What this proves:** The project records rack labels as metadata and identifies the missing real failure domains.

**What this does not prove:** It does not prove rack isolation, zone loss, cross-zone availability, or independent replica placement.

## RG-08 — Short-lived state change inside an observation gap

**Objective:** Create a short follower outage between two sparse Product observations. Check that the Lab detects the transient ISR change and Product does not invent an unobserved transition.

**Topology:** Three Kafka 4.4.0 broker/controller nodes. Lab monitor interval: 100 ms. Product snapshot interval: 60 seconds.

**Repetitions:** Lab: 5 isolated runs, 15,000 records per run. Historical Product integration passed five comparisons. The current P13 observer job was cancelled before these five Product comparisons completed.

**Result:** Lab observed ISR 3→2→3 in each run. It preserved 75,000 of 75,000 confirmed writes. The sparse Product endpoints were equal. Product must report `RECOVERY_NOT_OBSERVED`, not claim that no transient change occurred, and keep the observation-gap limitation visible.

**Evidence:**
- [Lab run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838)
- [Historical Product integration run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604)
- [P13 Product/Lab integration run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048)

**What this proves:** The tested transient ISR change can occur between sparse snapshots. The Lab verifier preserved the confirmed writes. The Product assertion tests that sparse observations do not invent a transition.

**What this does not prove:** It does not prove that Product can detect every transient event. It proves the opposite limit: events between observations can remain unobserved. It does not establish a maximum detection delay.

## RG-09 — Transaction coordinator and transaction-state recovery

**Objective:** Fail the transaction coordinator or a broker hosting transaction-state replicas. Verify committed, aborted, and unresolved transactions with an independent `read_committed` reader.

**Topology:** Not available in the current Lab profile.

**Repetitions:** 0 accepted repetitions.

**Result:** **BLOCKED.** The Lab has no transactional workload, transaction-outcome ledger, coordinator failure procedure, or independent `read_committed` verifier.

**Evidence:**
- [Lab scenario specification](https://github.com/KrishCodesw/recoveryguard-lab/blob/599116fe715903177d48cbbea8a6e62d34bf9e09/docs/stage-3.6-scenario-specification.md)

**What this proves:** The missing transaction test components and required evidence are recorded.

**What this does not prove:** It does not prove transaction coordinator recovery, transaction-state durability, commit/abort correctness, or transactional application integrity.

## Overall limitations

1. **Test scope:** The validated profile is Apache Kafka 4.4.0 with the recorded Docker Compose KRaft topologies and JDK 17. Other Kafka distributions, versions, security modes, and deployment topologies are not covered by this report.
2. **Observation gaps:** A metadata snapshot uses multiple Admin API requests. It is not an atomic cluster snapshot. A short event can start and end between observations.
3. **Causality:** Timeline order is observation order. It does not prove the cause of a state change.
4. **Data proof:** Kafka metadata cannot prove record preservation. Record integrity requires a separate complete expected-write source and a separate readback source.
5. **Evidence provenance:** Stored hashes detect changes against the stored hashes. They do not authenticate the source or prove that a producer or readback system is trusted.
6. **Failure domains:** The current Lab cannot prove disk replacement, real rack/AZ loss, or transaction coordinator recovery.
7. **Recovery claims:** RG-04 and RG-05 have accepted Lab evidence only within their declared scopes. Product integration has not been run for these scenarios.
8. **Operating model:** Product is a local Java CLI with SQLite. It has no distributed Agent, central service, customer deployment control plane, or production support policy.
9. **Compatibility:** The tested Kafka 4.4.0 profile does not establish support for all Kafka 4.4.0 deployments.

## Architecture: built and target

| Area | Built and verified in Product | Target direction — not implemented |
|---|---|---|
| Runtime | Local Java 17 command-line application | Customer-side service and/or local Agent |
| Collection | Read-only Kafka Admin API calls | Managed and scheduled collection with supported deployment profiles |
| Metadata | Broker/rack labels, topics, partitions, leader, replicas, ISR, ELR fields, feature metadata, and KRaft quorum metadata | Broader evidence sources with versioned compatibility contracts |
| Evidence | Bounded snapshots, timeline, SQLite schema v4, stored hash checks | Distributed evidence catalog, object storage, authenticated evidence provenance |
| Record integrity | Optional external producer/readback JSON evidence evaluated outside Kafka record consumption | Customer-approved application evidence connectors and provenance controls |
| Decision | Separate recovery and data-integrity checks, pure VerdictEngine, JSON report schema v5 | Approved external validation profile and stable customer API |
| Security and operations | CLI client properties and documented manual file-access controls | Managed secrets, RBAC, audit, retention, backup/restore, release, and support operations |

The target column is not a description of current code. Do not use it as a product capability statement.

## Level A disposition

**Level A is not signed off.** RG-04 and RG-05 Lab acceptance is complete. Product Observer integration and other applicable Level A requirements remain open. RG-03, RG-07, and RG-09 remain blocked by missing infrastructure or test systems.

Level A can be signed off only after the remaining applicable Product integration and research-prototype requirements pass. RG-04 and RG-05 no longer block Lab scenario acceptance. Do not treat their Lab results as Product integration results.
