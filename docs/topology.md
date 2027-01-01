# Supported local topology — RecoveryGuard Product

**Document type:** Topology and limits  
**Status:** Research prototype (Level A)  
**Applies to:** `KrishCodesw/recoveryguard-lab` Lab repository (Product observes it read-only)

## 1. Default local profile — three-broker combined KRaft

The default Lab Compose profile (`docker-compose.yml`) starts a three-node Apache Kafka 4.4.0 cluster.

| Setting | Value |
|---|---|
| Kafka image | `apache/kafka:4.4.0` |
| Nodes | 3 |
| Process roles | `broker,controller` on all 3 nodes |
| Controller quorum | 3 voters (KRaft) |
| Default replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Listener security | PLAINTEXT (local testing only) |
| Broker log storage | Temporary filesystem (tmpfs) |
| Fault proxy | Toxiproxy 2.12.0 (isolated client path) |

### Host endpoints

| Node | Host endpoint |
|---|---|
| kafka-1 | `localhost:29092` |
| kafka-2 | `localhost:39092` |
| kafka-3 | `localhost:49092` |

Inside the Compose network: `kafka-1:19092`, `kafka-2:19092`, `kafka-3:19092`.

## 2. Alternative profiles

| Profile | Compose file | Purpose |
|---|---|---|
| Three-broker combined | `docker-compose.yml` | RG-00, RG-01, RG-06, RG-08 |
| Six-broker reassignment | `docker-compose.rg02.yml` | 3 dedicated controllers + 6 broker-only nodes; RG-02, RG-04 |

## 3. Limits and what this topology is NOT

This topology is for local development and controlled experiments. It is **not** a production deployment template.

- **Plaintext listeners must not be exposed to untrusted networks** or used with production data.
- **Local rack labels are not an availability-zone test.** They do not reproduce independent physical or cloud failure domains.
- **No TLS/SASL** is configured in the default profile. Security controls are deferred to Level B.
- **Broker data uses a temporary filesystem.** It disappears when the container stops (not just when it is removed) and is removed when the container is removed. A new cluster after container removal starts with clean broker data. Do not restart brokers expecting logs to remain.
- **Controller-only quorum loss cannot be isolated** in the combined profile because stopping a node also removes a broker. Use the dedicated-controller profile for RG-04.
- **Independent data-disk failure cannot be tested** against the shared log path because `metadata.log.dir` is not set and broker log storage also holds the KRaft metadata log. Do not run destructive storage tests against it.
- **No real PVC replacement** — the Compose Lab is not a Kubernetes/Strimzi deployment.

## 4. Product observation boundary

The RecoveryGuard Product Observer connects to this topology read-only via the Kafka Admin API. It must not:

- create a Kafka Consumer or join consumer groups;
- poll topic records or commit offsets;
- produce records;
- create or delete topics, alter configuration, or change assignments;
- trigger leader election or recovery.

The Observer does not install broker plugins and does not require customer application changes for metadata collection.

## 3. Extended profiles and blockers (P14.8)

See [blockers.md](blockers.md) for the topology profile table (three-broker combined, six-broker reassignment, dedicated controllers, and separate storage), resource guidance, and the RG-03/RG-07/RG-09 external blocker records. The separate-storage profile and independent failure-domain infrastructure are not available locally; RG-03 and RG-07 remain BLOCKED and no rack label is treated as proof of physical independence.
