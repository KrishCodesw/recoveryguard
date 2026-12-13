# Packaging — RecoveryGuard Product

**Document type:** Packaging and operations  
**Status:** Research prototype (Level A)  
**Applies to:** `KrishCodesw/recoveryguard` Product repository  

This document describes how to build the runnable Product JAR, run the documented commands, and reproduce the sample report and evidence bundle from a real Lab run.

## 1. Prerequisites

- **JDK 17** (Temurin or equivalent)
- **Maven 3.9 or later**
- Network access to the Kafka bootstrap endpoint and all broker endpoints returned by Kafka metadata
- (For sample generation only) Docker Engine with Docker Compose, and a running Lab Kafka cluster

## 2. Build the runnable Product JAR

Run from the Product repository root (`recoveryguard/`):

```bash
mvn --batch-mode --no-transfer-progress clean verify
```

This compiles the source, runs the unit test suite, and packages a shaded runnable JAR:

```text
target/recoveryguard-0.1.0-SNAPSHOT.jar
```

The JAR is shaded with all runtime dependencies and carries `Main-Class: com.recoveryguard.observer.RecoveryCaptureMain` in its manifest.

## 3. Run the documented commands

### 3.1 Help smoke test

```bash
java -jar target/recoveryguard-0.1.0-SNAPSHOT.jar --help
```

Expected output: usage text listing all supported options and exit codes, exiting with code `0`.

### 3.2 Bounded evidence capture against a live Kafka cluster

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--bootstrap-server localhost:29092 --observations 20 --interval-ms 1000 --database ./data/recoveryguard.db --report ./reports/investigation.json'
```

Or directly with the shaded JAR:

```bash
java -jar target/recoveryguard-0.1.0-SNAPSHOT.jar \
  --bootstrap-server localhost:29092 \
  --observations 20 \
  --interval-ms 1000 \
  --database ./data/recoveryguard.db \
  --report ./reports/investigation.json
```

### 3.3 Evaluate stored evidence

```bash
java -jar target/recoveryguard-0.1.0-SNAPSHOT.jar \
  --database ./data/recoveryguard.db \
  --evaluate-investigation <investigation-uuid> \
  --capture-id <capture-uuid>
```

## 4. Example configuration (no secrets)

See `docs/samples/config/example-client.properties` for a placeholder-only Kafka client configuration. It contains no real credentials, broker addresses, or secrets. Substitute your own values before use.

## 5. Generate a sample report and evidence bundle from a real Lab run

This procedure uses a real Lab Kafka 4.4.0 KRaft cluster and the Product Observer to produce a sample JSON report (schema v5) and a sample SQLite evidence bundle. Both are **documentation samples only** — they are not committed to source control.

### 5.1 Start the Lab cluster

From the Lab repository root (`recoveryguard-lab/`):

```bash
docker compose up -d --wait --wait-timeout 240
bash scripts/smoke-test.sh
```

The three-broker combined KRaft profile exposes:

| Node | Host endpoint |
|---|---|
| kafka-1 | `localhost:29092` |
| kafka-2 | `localhost:39092` |
| kafka-3 | `localhost:49092` |

### 5.2 Run the Product Observer capture

From the Product repository root:

```bash
java -jar target/recoveryguard-0.1.0-SNAPSHOT.jar \
  --bootstrap-server localhost:29092 \
  --observations 10 \
  --interval-ms 2000 \
  --timeout-ms 10000 \
  --deadline-ms 120000 \
  --database ./data/recoveryguard-sample.db \
  --report ./reports/sample-report.json
```

This produces:

| Output | Path |
|---|---|
| Sample JSON report (schema v5) | `./reports/sample-report.json` |
| Sample evidence bundle (SQLite store) | `./data/recoveryguard-sample.db` |

The SQLite database contains the investigations, observations, timeline entries, and poll-attempt ledger collected from the real Lab cluster. The JSON report is validated against `docs/report-v5.schema.json`.

### 5.3 Stop and clean up the Lab cluster

```bash
docker compose down --volumes --remove-orphans
```

## 6. Exit codes

| Code | Meaning |
|---|---|
| 0 | Validated |
| 10 | Failure |
| 20 | Inconclusive / not observed |
| 30 | Invalid input |
| 40 | Execution error |

## 7. Limitations

- The Product is a local Java CLI, not a distributed Agent platform.
- No TLS/SASL support in this release; PLAINTEXT listeners only.
- Evidence hashes verify stored-evidence integrity, not source authenticity.
- Metadata cannot prove record integrity or acknowledged-write durability.
- Do not expose local plaintext Lab listeners to untrusted networks.

## 8. Related documents

- [Product architecture](architecture.md)
- [Observer operations](observer.md)
- [CLI configuration and exit codes](cli.md)
- [Versioned report schema v5](report-v5.schema.json)
- [Validation contract](validation-contract.md)
- [Verdict Engine decision table](engine-decision-table.md)
- [Supported local topology](topology.md)
