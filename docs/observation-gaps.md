# Observation attempt and gap evidence

## Poll ledger

Each scheduled poll has a zero-based index, start time, completion time,
overall status, optional sample time, source results, snapshot reference, and
failure detail. Source results use COMPLETE, PARTIAL, FAILED, or UNAVAILABLE.
A COMPLETE poll requires a sample timestamp, a snapshot reference, and only
complete source results. A FAILED poll has no sample or snapshot reference.
A PARTIAL poll keeps a sample and snapshot reference when a valid snapshot
exists. If core metadata is malformed or incomplete before a snapshot can be
built, the partial poll has no sample or snapshot reference. It still retains
completed, failed, and unavailable source results.

The collector records cluster, broker, topic/partition, and feature-metadata
source results. A failure in the current Admin API collection sequence is
recorded as a failed metadata-collection source. It does not create a snapshot.

## Persistence

SQLite schema version 4 adds an append-only `poll_attempts` table. The table
uses a capture UUID that is independent of the investigation UUID and Kafka
cluster ID. This allows the first poll to fail and still be retained without
a fabricated cluster identity. Payload hashes protect stored poll evidence
against accidental or unauthorised modification. They do not prove source
authenticity. Existing schema-v3 investigations remain readable; schema
initialisation creates the additive table.

Poll attempts are written before snapshots are added to an investigation.
Attempts are loaded in attempt-index order and their hashes are verified
before verdict evaluation.

## Gap analysis and verdict effect

The deterministic `ObservationGapAnalyzer` reports:

- missing poll indexes, and idle-delay gaps greater than the larger of 1.5
  times the configured interval or one second;
- failed poll attempts;
- partial source collection;
- stale samples when a maximum sample age is configured;
- conflicting snapshots with the same sample timestamp but different refs.

Without a configured cadence, elapsed time alone does not prove a missing
poll. Without a maximum sample age, no stale-sample finding is inferred.

The evaluator always emits `EVIDENCE_OBSERVATION_GAPS`. It returns PASS only
when no configured gap rule finds a problem. A gap makes dependent recovery
proof and coverage checks INCONCLUSIVE. A proven invariant violation retains
precedence. The evaluator does not invent unseen Kafka events or causes.

## Capture behaviour and limits

The CLI records each poll attempt, continues after a failed poll, and stores
every successful snapshot under a contiguous observation index. If no poll
succeeds, it reports the capture UUID; the failed poll evidence remains in
SQLite. If at least one poll succeeds, it completes the metadata investigation
and evaluates it against the requested poll count. Missing successful samples
therefore prevent a positive coverage result.

Use `--interval-ms` to set the wait between the completion of one poll and the
start of the next poll. The analyzer measures this idle delay. It does not count
the time spent collecting metadata as a missed poll. A value of zero disables
cadence inference. Use `--max-sample-age-ms` to set a stale-sample limit; zero
disables this rule. The machine-readable capture report uses schema version 4
and includes poll attempt counts, status counts, and detailed gap findings.

The Admin API collector still runs its core metadata requests as a sequence.
When a core request fails, the poll ledger identifies the failed source
(cluster identity, broker metadata, or topics/partitions). Earlier completed
sources remain COMPLETE. The failed source is FAILED. Later sources are
UNAVAILABLE because the sequence stopped before they were collected.
Feature metadata is collected separately and records COMPLETE, FAILED, or
UNAVAILABLE. Each requested source records its request start and completion times. A source
that was not attempted has no request timestamps. The poll ledger also records
the overall attempt start and completion times.

The evidence is observational. It does not prove atomic cluster state,
causality, record integrity, or events that start and end between polls.

## Feature metadata preflight

The Lab feature-metadata preflight collects snapshots without waiting for
`finalizedFeaturesEpoch` to remain stable. Kafka can advance this epoch during
a metadata snapshot reload even when finalized feature values remain equal.
The Product retains the epoch as source evidence, but an epoch-only difference
does not create a semantic feature-change event.

The Product compares finalized feature ranges across observations. It compares
broker-supported feature ranges only when both observations identify the same
known source broker. A change in the responding broker alone does not prove a
feature change.

## Source-level collection findings (P14.8)

`ObservationGapAnalyzer` now emits source-level findings for every non-complete
source result in a poll attempt, in addition to the poll-level findings:

- `SOURCE_FAILURE` for a `FAILED` source;
- `SOURCE_PARTIAL` for a `PARTIAL` source;
- `SOURCE_UNAVAILABLE` for `UNAVAILABLE` or `UNSUPPORTED` sources.

Each finding carries the poll attempt evidence reference, the source evidence
reference when present, the source name, status, and detail. Findings are
deterministic and do not infer causes or unseen events. This covers source
failure, partial response, unavailable/unsupported metadata, stale intervals,
and missing polls beyond the RG-08 path; unit tests in
`ObservationGapAnalyzerTest` cover these cases. Real-cluster scenario evidence
for these paths outside RG-08 is not claimed.
