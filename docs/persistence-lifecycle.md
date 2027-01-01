# Persistence and evidence lifecycle contract

**Component:** `com.recoveryguard.persistence`  
**Scope:** SQLite evidence store, migrations, writer model, retention, export/import, backup/restore, corruption handling.  
**Status:** Implemented controls are unit-tested locally; CI and real Kafka integration evidence must be recorded on the PR head before any Definition of Done item is closed.

## 1. Schema versions and compatibility policy

- The current SQLite evidence schema is version `6` (`SQLiteEvidenceStore.CURRENT_SCHEMA_VERSION`).
- The oldest schema this build can migrate in place is version `3` (`MIN_SUPPORTED_SCHEMA_VERSION`). Versions 3, 4, 5 and 6 are covered by tests.
- An existing database with an investigation `schema_version` below 3 or above 6 is rejected. It is never silently downgraded or rewritten.
- Older snapshot payloads stay byte-for-byte unchanged. Missing additive fields decode as explicit `UNAVAILABLE` evidence with a detail string; they are never decoded as empty, zero, or healthy.
- Upgrades are additive and forward-only. Downgrade is not supported. To return to an older build, restore a backup taken before the upgrade.
- Schema changes must update `CURRENT_SCHEMA_VERSION`, add a migration covered by a migration test, and update this document.

## 2. Migration and rollback behaviour

- `initialize()` runs schema creation and every migration in one SQLite transaction. A failure rolls back all schema changes, newly created objects, and `schema_version` updates, leaving the previous schema and rows intact.
- Test coverage:
  - migration from a v3 investigation row, including adding `capture_id` and `requested_observation_count`;
  - migration from every released schema version (3, 4, 5, 6);
  - rejection of newer (7) and older unsupported (2) versions without losing rows;
  - failed timeline-table rebuild rollback with the legacy table and row count preserved.
- Migration rollback means "the transaction is rolled back". It is not a downgrade of an already upgraded database. Use `backup`/`restore` for downgrade.

## 3. Writer model and locking

- One process writes one SQLite database at a time, coordinated by the canonical-path sidecar `CaptureLock`. A second writer fails fast instead of mixing evidence.
- SQLite runs in WAL mode with `synchronous=FULL` and `busy_timeout=5000` ms. Connections are opened per operation and closed by try-with-resources.
- Every write transaction takes SQLite's write lock first (a no-op `UPDATE` on the active investigation row) before validating contiguous indexes or hashing rows. This avoids deferred-transaction upgrade failures under concurrent writers.
- Append-only triggers reject `UPDATE` and `DELETE` on observations, timeline entries, poll attempts, and audit events. Controlled deletion in `EvidenceLifecycleService` is the only path that temporarily removes the delete trigger inside a single transaction.
- Test coverage: two concurrent writers racing to append observation index 0 produce exactly one success and one controlled failure, with a valid contiguous ledger.

## 4. Retention, cleanup, and disk-full behaviour

- `EvidenceLifecycleService.cleanup(now, maxAge, maxInvestigations, heldIds, actor)` deletes only eligible investigations:
  - `IN_PROGRESS` investigations are never deleted;
  - IDs in the legal-hold set are never deleted;
  - age is measured from `completed_at`, or `started_at` when not completed;
  - when the retained count exceeds `maxInvestigations`, oldest eligible records are deleted until the cap is met or only protected records remain.
- Deletion removes observations, timeline entries, and poll attempts for the investigation. When no other investigation references the same capture ID, the capture poll ledger is deleted too.
- Audit events are retained independently of investigation deletion and are append-only.
- Disk-full/storage failures: a failed write transaction rolls back and preserves the last valid evidence state. A storage trigger failure test proves that a failed observation append leaves the existing ledger intact and verifiable. SQLite returns a failure instead of a partial row.
- Operators must monitor free disk space and alert before exhaustion. There is no automatic deletion on low disk; retention cleanup is explicit and audited. A full volume can still prevent new captures or reports, which fail closed.
- Test coverage: age, retained-count, hold, and active-state behavior; failed-write rollback with integrity verification.

## 5. Portable export format and verification

`EvidenceLifecycleService.exportInvestigation` writes UTF-8 JSON with:

- `exportFormat` = `recoveryguard-evidence-export`, `formatVersion` = `1`;
- export time, product version, and source schema version;
- the investigation metadata;
- ordered poll attempts, observations, and timeline entries with their stored SHA-256 hashes;
- a `manifest` with `algorithm` (`SHA-256`), record count, and a digest over the canonical unsigned bundle.

Rules:

- Export refuses to write if stored hashes fail verification first.
- `verifyExport` re-validates every record hash, ordering, contiguous observation indexes, capture/investigation scope, timeline references, and the manifest digest.
- Tampered, truncated, malformed, wrong-version, or wrong-scope exports are rejected.
- Hashes detect accidental or unauthorized modification of the exported data. They are **not** a digital signature and do not authenticate the source.
- `exportInvestigationEncrypted` wraps the JSON in the authenticated encryption format described in [evidence-security.md](evidence-security.md).
- `importExport` validates the export, writes the investigation and rows in one transaction into a target database, refuses duplicate investigation IDs, and re-verifies stored evidence after import.
- Export size is bounded (64 MiB) and output files are written through a temporary file then moved into place.

## 6. Backup and restore

- `backup(destination, actor)` uses SQLite `VACUUM INTO` to take a consistent online backup while the database is active. [VACUUM INTO](https://www.sqlite.org/lang_vacuum.html) is safe with concurrent readers and produces a compact standalone database file. The destination must not exist. The backup is checked with `PRAGMA integrity_check` and restricted permissions are applied where supported.
- `restore(backup, targetDatabase, actor, productVersion)` checks the backup integrity before copying, writes through a temporary file, atomically replaces the target when the filesystem supports it, removes stale `-wal`/`-shm` sidecars, re-runs initialization/migrations, verifies every restored investigation's evidence hashes, and appends a `RESTORE` audit event.
- A corrupt backup is rejected and the existing target database remains unchanged.
- Backup files and encrypted exports inherit the same sensitivity as the live database. Protect them with restrictive permissions and encrypt them before moving them off-host. Backups are **not** encrypted by this tool; use full-volume or archive encryption for backup storage.
- Test coverage: backup during an active investigation, continued writes after backup, restore reproducing the backup point, and corrupt-backup rejection without target damage.

## 7. Interrupted writes and corrupted evidence

- Process interruption: investigations left `IN_PROGRESS` are marked `INTERRUPTED` by `recoverInterruptedInvestigations()` before a new capture or evaluation starts. They are never resumed or treated as complete.
- Corrupted rows: stored payload hashes are verified before loading, exporting, completing, or reporting. A mismatch raises `PersistenceException`; evidence is rejected, never repaired into a positive verdict.
- Truncated or invalid export JSON, modified manifest, missing key, and tampered ciphertext are rejected.
- A database file that is not a valid SQLite database fails initialization instead of being treated as empty.
- Useful operator action: stop new captures, preserve the database and sidecars for investigation, restore the most recent verified backup, and record the incident.

## 8. Operator commands

The lifecycle CLI is `EvidenceLifecycleMain` (see [CLI reference](cli.md#evidence-lifecycle-commands)). Supported commands: `export`, `verify-export`, `import-export`, `delete`, `cleanup`, `backup`, `restore`, `audit`. All mutating commands require an authorized role; see [evidence-security.md](evidence-security.md).

## 9. Known limitations

- SQLite is single-host local storage; there is no replication or distributed consensus.
- Downgrade requires restore from backup.
- Database file encryption is delegated to the host volume or filesystem, while portable exports support passphrase-based authenticated encryption.
- Automatic background retention and disk-space alerting are not implemented; operators run `cleanup` and monitor the filesystem.
- Export/import does not transfer audit events; audit records stay in each database.
- Real storage-full conditions were simulated with a failing SQLite write trigger, not by exhausting a physical filesystem.
