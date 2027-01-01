# Evidence security, access, and threat model

**Scope:** Encryption boundary, export/deletion, authentication/authorization, audit events, threat model.  
**Status:** Local controls are implemented and unit-tested. Real multi-user authentication is not provided by the local CLI; operating-system identity remains the authentication boundary. Do not treat this as production security approval.

## 1. Encryption boundary and key model

Two separate layers apply:

| Layer | Mechanism | Key owner / storage | Notes |
|---|---|---|---|
| At-rest database volume | Host or filesystem volume encryption (for example BitLocker, LUKS, cloud disk encryption) supplied by the operator | Operator / platform key management | SQLite database and `-wal`/`-shm` sidecars are **not** encrypted by RecoveryGuard itself. The approved deployment boundary is an encrypted volume with restrictive permissions. |
| Portable exports | Built-in authenticated encryption, `RGXENC1` format: PBKDF2-HMAC-SHA256 (210,000 iterations, 16-byte salt) → AES-256-GCM (12-byte nonce, 128-bit tag) | Operator-supplied passphrase via `--key-file` or `--key-env <VAR>` | Protects JSON exports and archives moved between hosts. Never pass key values as arguments. |

Key handling rules:

- Passphrase must be at least 8 characters. Use a high-entropy secret from a secret manager, not a human password.
- Key material is read from a restricted file first line or environment variable. It is not written to logs, reports, audit events, or command output. Test coverage confirms output contains no key material or plaintext cluster IDs.
- Key rotation for exports: decrypt and re-export with the new key, or call `EvidenceEncryption.rotate`. Old files remain decryptable with the old key until re-encrypted; delete old copies per retention policy. There is no automatic key rotation scheduler.
- Key loss makes encrypted exports unrecoverable. Back up the key separately from the encrypted export, using a different access path.
- Backup implication: database backups (`backup` command) are plain SQLite files and must be stored on encrypted storage with restrictive permissions. Encrypted exports are encrypted, but the key must be stored separately.
- Failure behaviour: wrong key, truncated header, tampered ciphertext, or authentication tag failure raises an error and returns no plaintext.
- The database volume encryption is an operator control; unit tests cover export encryption, not host volume encryption.

## 2. Export and deletion semantics

Export:

- `export` produces JSON with per-record SHA-256 hashes and a manifest; `--key-file`/`--key-env` produces the encrypted envelope.
- `verify-export` checks hashes and manifest after transfer. Hashes detect modification but are **not** source authentication.
- `import-export` validates the bundle, writes in one transaction, refuses duplicate investigation IDs, and re-verifies stored hashes.

Deletion:

- `delete` removes investigation rows, observations, timeline entries, and (when unreferenced) capture poll attempts in one transaction. It is refused for `IN_PROGRESS` investigations.
- `cleanup` applies age, retained count, active-state and legal-hold rules (see [persistence-lifecycle.md](persistence-lifecycle.md)).
- Audit events are retained after investigation deletion.
- Deletion does **not** erase copies already exported or backed up. Operators must delete exported files and expire backups under their retention policy. Database pages may remain recoverable in SQLite free pages or filesystem snapshots until the database is vacuumed/rewritten or storage is sanitized; treat secure erasure as a host-storage responsibility.
- Deletion is recorded as a `DELETE` audit event with counts.

## 3. Authentication, authorization, and roles

The local CLI authenticates through the operating-system account and file permissions. There is no network service, password database, or multi-user session layer. Access to the database file itself must be restricted to the service account and authorized investigators (POSIX `0600`/`0700` or equivalent ACLs).

Within commands, an explicit role policy (`EvidenceAccessControl`) gates lifecycle actions. Role selection uses `--role` or `RECOVERYGUARD_ROLE`; default is `VIEWER`. Actor identity uses `--actor`, then `RECOVERYGUARD_ACTOR`, then the OS user name.

| Action | VIEWER | OPERATOR | ADMIN |
|---|---|---|---|
| View investigation / verify export (`VIEW_INVESTIGATION`) | yes | yes | yes |
| View audit log (`VIEW_AUDIT`) | yes | yes | yes |
| Export evidence (`EXPORT_EVIDENCE`) | no | yes | yes |
| Backup / restore (`BACKUP_RESTORE`) | no | yes | yes |
| Delete / retention cleanup (`DELETE_EVIDENCE`) | no | no | yes |
| Import evidence (`IMPORT_EVIDENCE`) | no | no | yes |
| Manage configuration (`MANAGE_CONFIG`) | no | no | yes |

- Denied actions fail with `Access denied` and exit code `30` (invalid input) and append an `AUTHORIZATION_DENIED` audit event when the database exists and permits the append.
- Because role selection is local and operator-controlled, it provides separation-of-duty checks and auditability, not tamper-proof authorization against someone with full filesystem/database write access. Protect the database and process environment.
- Capture commands record `ACCESS` and `CONFIG_CHANGE` audit events in the capture database.
- `evaluate-investigation` records an `ACCESS` event.

## 4. Audit events

Events are persisted in the append-only `audit_events` table (schema v6). Stored fields: event ID, timestamp, actor, action, resource type, resource ID, outcome, detail.

Actions: `ACCESS`, `EXPORT`, `IMPORT`, `DELETE`, `CONFIG_CHANGE`, `BACKUP`, `RESTORE`, `ENCRYPTION_FAILURE`, `AUTHORIZATION_DENIED`.

Rules:

- Audit records cover access, export, deletion, import, backup/restore, configuration changes, and authorization denials.
- Detail text is passed through `SensitiveValueRedactor` before storage. Tests insert JAAS and keystore password text and verify neither secret is retained.
- Audit rows cannot be updated or deleted (`audit_events_no_update`, `audit_events_no_delete` triggers).
- Audit records do not include Kafka message payloads or record contents; the Observer does not read records.
- Audit events stay in their database and are not transferred by export/import.

## 5. Threat model

| Threat | Examples | Mitigation | Test / residual risk |
|---|---|---|---|
| Malicious or malformed evidence | Crafted export JSON, huge arrays, wrong format version, duplicate IDs, hash mismatch, malicious payload text | Strict validation, record count and size limits (64 MiB), schema/version checks, per-record hash and manifest verification, duplicate investigation rejection, output paths written atomically | `EvidenceLifecycleTest` tamper/format/truncation tests; `RecordEvidenceBoundaryTest`; residual: hashes do not authenticate the source, so a malicious party who can rewrite both data and manifest is not cryptographically prevented |
| Compromised credentials | Leaked Kafka password or export key; literal secret in config; secret echoed in error/log | Secret indirection (`env:`/`file:`), rejection of literal sensitive values, redacted diagnostics and audit details, restrictive file permissions, passphrase not echoed | `KafkaClientPropertiesTest`, `EvidenceLifecycleCliTest.configurationErrorsDoNotLeakSecretValuesInCliDiagnostics`, `SensitiveValueRedactorTest`; residual: host compromise can read environment and key files |
| Tampered storage | Modified SQLite payload, dropped trigger, altered export, corrupt backup, swapped backup file | Append-only triggers, per-record hashes verified on load/export/complete/restore, SQLite integrity check, backup/restore verification, integrity failure rejects evidence | `SQLiteEvidenceStoreTest.detectsPayloadModification`, `PersistenceLifecycleTest`, `EvidenceLifecycleTest`; residual: an attacker with full database write access can replace the whole database and its hashes; use filesystem permissions, backups, and external integrity anchoring |
| Denial-of-service inputs | Huge metadata responses, many brokers/topics/partitions, huge exports/imports, slow Kafka, unbounded retries, disk fill, malformed future responses | Capture limits (1000 brokers, 5000 topics/partitions, 200 observations, bounded timeout/deadline, max 3 retries with backoff), non-retry of authorization errors, export size cap, bounded negative values, fail-closed storage errors | Existing collector limit tests; `PersistenceLifecycleTest` storage-failure test; `OperationalMetadataCollectorTest` malformed/timeout tests; residual: a full disk or very large legitimate cluster can still stop capture; operators monitor capacity |
| Unauthorized access or action | Viewer tries export/delete; operator tries delete; role misconfiguration | Role permission matrix, denial audit events, OS file permissions | `EvidenceAccessControlTest`, `EvidenceLifecycleCliTest`; residual: local role is advisory separation-of-duty, not protection from a local administrator |
| Interrupted process or partial write | Kill during capture, failed write, restored stale backup | Startup interruption marking, transaction rollback, write-lock ordering, append-only staging, backup restore verification | `SQLiteEvidenceStoreTest`, `PersistenceLifecycleTest`; residual: uncommitted WAL frames are resolved by SQLite |
| Key failure / loss | Wrong passphrase, tampered ciphertext, lost key | Authenticated encryption fails closed; key file/env separation documented | `EvidenceEncryptionTest`; residual: lost key means unrecoverable exports |

## 6. Residual security decisions

- The prototype uses a local CLI; it does not provide a network service, SSO, or per-user database accounts.
- Host volume encryption is an operator-supplied control and is not tested by this repository.
- Append-only triggers and hashes are integrity mechanisms within the local database, not protection against a database administrator who deliberately rewrites all evidence.
- Real TLS/SASL Kafka transport testing is tracked separately in [kafka-security.md](kafka-security.md).
