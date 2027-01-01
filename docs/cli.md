# RecoveryGuard CLI reference

## Commands

### Capture evidence and produce a final result

Run a bounded, read-only Kafka metadata capture. The command evaluates the collected evidence through RecoveryEvidenceEvaluator and the pure VerdictEngine.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--bootstrap-server localhost:29092 --observations 20 --interval-ms 1000 --database ./data/recoveryguard.db --report ./reports/investigation.json'
```

Add an independent record-integrity bundle when one is available. Supply its expected Lab run ID. RecoveryGuard rejects a run ID, cluster ID, or topic scope mismatch.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--bootstrap-server localhost:29092 --database ./data/recoveryguard.db --report ./reports/final.json --record-evidence ./evidence/record-integrity.json --expected-run-id <lab-run-id>'
```

### Evaluate stored evidence

Use the SQLite evidence database, investigation ID, and capture ID. The command verifies stored hashes, loads the snapshots and timeline, loads the poll-attempt ledger, evaluates the optional record bundle, and creates the same final report.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--database ./data/recoveryguard.db --evaluate-investigation <investigation-uuid> --capture-id <capture-uuid> --report ./reports/final.json'
```

Add --record-evidence <file> --expected-run-id <lab-run-id> to include independent record-integrity evidence.

The capture ID selects the poll-attempt ledger. The operator must supply the capture ID that belongs to the investigation. The current persistence schema does not cryptographically bind these two IDs.

## Options

| Option | Default | Meaning |
|---|---:|---|
| --bootstrap-server | Required for capture | Kafka bootstrap endpoint list |
| --client-config | None | Kafka client properties file |
| --database | recoveryguard-evidence.db | SQLite evidence database |
| --observations | 5 | Poll count, 2–200 |
| --interval-ms | 1000 | Delay between polls, 0–600000 |
| --timeout-ms | 10000 | Per-request timeout, 100–120000 |
| --deadline-ms | 300000 | Overall deadline, timeout–3600000 |
| --max-sample-age-ms | 0 | Maximum sample age; 0 disables this policy |
| --report | stdout | JSON report file |
| --record-evidence | None | Optional independent record-integrity JSON bundle |
| --expected-run-id | Required with record bundle | Expected run ID from the Lab manifest |
| --evaluate-investigation | None | Existing completed investigation UUID |
| --capture-id | None | Capture UUID for the poll-attempt ledger |
| --help | — | Print usage |

Kafka client properties can contain credentials. Keep the file outside source control and restrict its file permissions. RecoveryGuard does not print its contents.

Sensitive Kafka properties (`sasl.jaas.config`, `ssl.key.password`, and any `.password`, `.passwd`, `.secret`, or `.token` property) must use secret indirection:

- `env:VARIABLE_NAME` reads the value from the process environment.
- `file:/path` reads the first line of a restricted file.

Literal credentials are rejected without echoing the value. Supported protocol values for validation are `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, and `SASL_SSL`; supported mechanisms are `PLAIN`, `SCRAM-SHA-256`, and `SCRAM-SHA-512`. Only `PLAINTEXT` has real Kafka integration evidence so far. See [kafka-security.md](kafka-security.md).

## Evidence lifecycle commands

`EvidenceLifecycleMain` manages retained evidence with role checks and audit records:

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.EvidenceLifecycleMain \
  '-Dexec.args=export --database ./data/recoveryguard.db --investigation <uuid> --output ./exports/evidence.json --role OPERATOR --actor alice'
```

| Command | Key options | Purpose |
|---|---|---|
| `export` | `--database`, `--investigation`, `--output`, optional `--key-file` or `--key-env` | Verified JSON or encrypted export |
| `verify-export` | `--input`, optional key | Re-check record hashes and manifest |
| `import-export` | `--input`, `--database`, optional key | Validate, import into one transaction, and re-verify |
| `delete` | `--database`, `--investigation` | Delete one non-active investigation |
| `cleanup` | `--database`, `--max-age-days`, optional `--max-investigations`, `--hold <uuid>` | Retention cleanup with active/held protection |
| `backup` | `--database`, `--output` | Consistent online SQLite backup |
| `restore` | `--database`, `--input` | Verify and restore a backup |
| `audit` | `--database` | List append-only audit events |

Role selection: `--role` or `RECOVERYGUARD_ROLE` (`VIEWER` default, `OPERATOR`, `ADMIN`). Actor: `--actor`, `RECOVERYGUARD_ACTOR`, or OS user name. Key values are never passed as command arguments. `VIEWER` can view/verify/audit; `OPERATOR` can export and backup/restore; `ADMIN` can also delete, cleanup, and import. Denials are recorded as `AUTHORIZATION_DENIED` audit events when possible. See [evidence-security.md](evidence-security.md) and [persistence-lifecycle.md](persistence-lifecycle.md).

### Operational telemetry output

Add `--metrics <path>` to write a separate version 1 JSON telemetry document with collection duration percentiles, poll/source status counts, gap summary, storage file bytes, observer health, and verdict outcomes. It does not change report schema v5. Telemetry is local per invocation and is not a service health endpoint; see [operations.md](operations.md#4-structured-telemetry).

## Output contract

The command writes a human-readable summary to stderr. It writes the versioned JSON report to stdout or to the path set by --report. Every report is validated against [report schema v5](report-v5.schema.json) before it is written.

The report keeps recovery and data-integrity verdicts separate. Kafka broker version is reported as NOT_EXPOSED_BY_KAFKA_ADMIN_API; the Admin API evidence used here does not provide a reliable broker version field. Kafka health remains NOT_ASSESSED.

### Exit codes

| Code | Meaning |
|---:|---|
| 0 | Recovery and data-integrity scopes are both validated |
| 10 | A recovery or data-integrity failure is proven |
| 20 | Inconclusive, not observed, or data integrity not assessed |
| 30 | Invalid arguments or invalid/mismatched/unsupported evidence |
| 40 | Execution or validation error |

A metadata-only run normally returns 20 because it does not assess record integrity. A validated recovery verdict does not imply that records were preserved.

## Limits

- Metadata snapshots are not an atomic cluster view.
- Metadata does not prove record integrity.
- A record bundle hash does not authenticate its producer or readback source.
- The report's capture-to-investigation association is supplied by the operator. It is not authenticated by the current persistence schema.
- An unsupported Kafka broker version is not guessed.
