# Observation attempt and gap evidence

A poll attempt records its zero-based attempt index, start and completion time,
overall status, optional sample time, per-source results, snapshot reference,
and failure detail. Source results distinguish COMPLETE, PARTIAL, FAILED, and
UNAVAILABLE. An overall COMPLETE attempt requires a sample, a snapshot
reference, and complete source results.

The pure ObservationGapAnalyzer reports failed polls, partial collection,
stale samples, conflicting snapshots, and missing poll indexes. It reports a
missing poll from elapsed time only when an expected cadence is configured.
Without a configured cadence, it does not infer a missed poll from time alone.

A gap is evidence that the observation window is incomplete. It is not proof
that Kafka changed during the gap. No unseen event or causal sequence is
created. Consumers of these findings must return INCONCLUSIVE for checks that
depend on the affected interval. Proven invariant violations retain verdict
precedence.

The model is additive. Existing snapshot and timeline records remain readable.
