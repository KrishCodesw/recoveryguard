#!/usr/bin/env bash
set -euo pipefail

# exec:java runs in Maven's JVM. Keep the test harness alive so it can inspect
# the report; direct CLI use still returns the declared process exit code.
export MAVEN_OPTS="${MAVEN_OPTS:-} -Drecoveryguard.suppressSystemExit=true"

bootstrap_servers="${KAFKA_BOOTSTRAP_SERVERS:-localhost:29092}"
lab_dir=".ci/recoveryguard-lab"

# Convert MSYS paths only at native Windows Java boundaries. Maven runs in Linux
# containers and must continue to receive POSIX paths.
java_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -w "$1"
  else
    printf '%s\n' "$1"
  fi
}

# Build both executable codebases before invoking their entry points. The local
# target directories are ignored and may not exist on a fresh checkout.
echo "Building RecoveryGuard observer classes..."
mvn --batch-mode --no-transfer-progress -DskipTests compile

echo "Building independent RecoveryGuard Lab ground-truth JAR..."
mvn --batch-mode --no-transfer-progress -f "$lab_dir/ground-truth/pom.xml" -DskipTests package

lab_jar="$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
if [[ ! -s "$lab_jar" ]]; then
  echo "Lab ground-truth JAR was not created: $lab_jar" >&2
  exit 1
fi

cluster_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.ClusterInfoMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers}"
)"
printf '%s\n' "$cluster_output"
grep -Eq '^cluster.id=.+$' <<< "$cluster_output"
grep -Eq '^controller.id=[123]$' <<< "$cluster_output"
grep -Fxq 'broker.count=3' <<< "$cluster_output"
for broker_id in 1 2 3; do
  grep -Eq "^broker.id=${broker_id} " <<< "$cluster_output"
done

# Seed a deterministic fixture topic in Lab. This is test setup, not observer behavior.
(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create --if-not-exists \
    --topic recoveryguard-observer-check \
    --partitions 3 --replication-factor 3
)

topic_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.TopicPartitionInfoMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers}"
)"
printf '%s\n' "$topic_output"
grep -Eq '^topic.count=[1-9][0-9]*$' <<< "$topic_output"
grep -Fxq 'topic.name=recoveryguard-observer-check partition.count=3 internal=false' <<< "$topic_output"
grep -Eq '^partition.topic=recoveryguard-observer-check id=[0-2] leader=[123] replicas=[123,]+ isr=[123,]+$' <<< "$topic_output"

config_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.TopicConfigInfoMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers}"
)"
printf '%s\n' "$config_output"
grep -Eq '^topic.config.count=[1-9][0-9]*$' <<< "$config_output"
grep -Eq '^topic.config.entry topic=recoveryguard-observer-check key=min.insync.replicas value=.+ source=.+ sensitive=false$' <<< "$config_output"
grep -Eq '^topic.config.entry topic=recoveryguard-observer-check key=cleanup.policy value=.+ source=.+ sensitive=false$' <<< "$config_output"

snapshot_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.MetadataSnapshotMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers}"
)"
printf '%s\n' "$snapshot_output"

# Kafka can report COLLECTED feature metadata while the KRaft cluster is
# still advancing its finalized feature epoch. Wait for two consecutive
# successful Admin API snapshots with the same epoch before using this
# snapshot as the baseline for recovery and repeatability checks.
feature_epoch="$(grep -E '^feature.metadata.finalized.epoch=[0-9]+grep -Eq '^cluster.id=.+$' <<< "$snapshot_output"
grep -Eq '^observed.at=.+$' <<< "$snapshot_output"

grep -Fxq 'broker.count=3' <<< "$snapshot_output"
snapshot_fixture_partition_count="$(grep -c '^partition.topic=recoveryguard-observer-check ' <<< "$snapshot_output" || true)"
if [[ "$snapshot_fixture_partition_count" -ne 3 ]]; then
  echo "Expected 3 partitions for recoveryguard-observer-check; found $snapshot_fixture_partition_count." >&2
  exit 1
fi
for partition_id in 0 1 2; do
  grep -Eq "^partition.topic=recoveryguard-observer-check id=${partition_id} leader=[123] replicas=[123,]+ isr=[123,]+$" <<< "$snapshot_output"
done

echo "Cluster, topic/partition, topic config, and full snapshot Lab checks passed."

# Exercise the complete product capture path against Lab. The database and report
# stay in the runner's temporary directory; no Lab code or ground truth is imported.
capture_dir="${RECOVERYGUARD_EVIDENCE_DIR:-$(mktemp -d)}"
mkdir -p "$capture_dir"
# The Lab CLI requires its output directory to exist before run creation.
mkdir -p "$capture_dir/lab-runs"
failure_topic=""
rg06_topics=()
rg01_topic=""
rg08_topics=()
rg08_capture_pid=""
cleanup_integration() {
  local exit_code=$?
  if [[ -n "$failure_topic" ]]; then
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$failure_topic") >/dev/null 2>&1 || true
  fi
  for topic in "${rg06_topics[@]}"; do
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$topic") >/dev/null 2>&1 || true
  done
  if [[ -n "$rg01_topic" ]]; then
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$rg01_topic") >/dev/null 2>&1 || true
  fi
  if [[ -n "$rg08_capture_pid" ]] && kill -0 "$rg08_capture_pid" 2>/dev/null; then
    kill "$rg08_capture_pid" 2>/dev/null || true
    wait "$rg08_capture_pid" 2>/dev/null || true
  fi
  for topic in "${rg08_topics[@]}"; do
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 \
      --delete --topic "$topic") >/dev/null 2>&1 || true
  done
  if [[ "${RECOVERYGUARD_KEEP_EVIDENCE:-0}" != "1" ]]; then
    rm -rf "$capture_dir"
  else
    echo "Evidence retained at $capture_dir"
  fi
  exit "$exit_code"
}
trap cleanup_integration EXIT
capture_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/evidence.db --report ${capture_dir}/report.json"
)"
printf '%s\n' "$capture_output"
test -s "$capture_dir/evidence.db"
test -s "$capture_dir/report.json"
jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .observationCount == 3
  and .timelineEntryCount >= 3
  and .pollAttemptCount == 3
  and .pollAttemptStatusCounts.COMPLETE == 3
  and (.observationGapFindings | length) == 0
  and .evidenceIntegrity == "VERIFIED"
  and .observerHealth == "HEALTHY"
  and .kafkaHealth == "NOT_ASSESSED"
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and ([.validation.checkEvaluations[] | select(.checkId == "METADATA_FINAL_LEADER_IN_ISR" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
  and (.timeline | length) == .timelineEntryCount
' "$capture_dir/report.json" >/dev/null

# Healthy snapshots do not prove that a recovery transition was observed.
jq -e '
  .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED"
              and .outcome == "NOT_OBSERVED")] | length) == 1
  and (.validation.notObservedCheckIds | index("RECOVERY_TRANSITION_OBSERVED")) != null
' "$capture_dir/report.json" >/dev/null

echo "Recovery capture, SQLite persistence, integrity verification, and report checks passed."

# Repeat a stable capture. Compare the stable projection, not UUIDs or timestamps.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/repeat.db --report ${capture_dir}/repeat.json"
jq -S '{
  clusterId,
  observationCount,
  timelineEntryCount,
  initialBrokerCount,
  finalBrokerCount,
  initialPartitionCount,
  finalPartitionCount,
  detectedSignalCounts,
  timeline: [.timeline[] | {
    type, signal, observedBrokerIds, affectedBrokerIds, affectedPartitions
  }]
}' "$capture_dir/report.json" > "$capture_dir/first-stable.json"
jq -S '{
  clusterId,
  observationCount,
  timelineEntryCount,
  initialBrokerCount,
  finalBrokerCount,
  initialPartitionCount,
  finalPartitionCount,
  detectedSignalCounts,
  timeline: [.timeline[] | {
    type, signal, observedBrokerIds, affectedBrokerIds, affectedPartitions
  }]
}' "$capture_dir/repeat.json" > "$capture_dir/second-stable.json"
cmp "$capture_dir/first-stable.json" "$capture_dir/second-stable.json"

# The scenario stops broker 1. Recovery capture must bootstrap through the
# remaining brokers so that it can continue observing during that failure.
failure_bootstrap_servers="${KAFKA_FAILURE_BOOTSTRAP_SERVERS:-localhost:29092,localhost:39092,localhost:49092}"

# Run a controlled leader failure while RecoveryGuard polls metadata.
 # Unique run and topic names isolate parallel runs and interrupted prior runs.
failure_run="observer-integration-$(date -u +%Y%m%dT%H%M%SZ)-$$-${RANDOM}"
failure_topic="recoveryguard-observer-${failure_run}"
(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create \
    --topic "$failure_topic" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=delete \
    --config retention.ms=86400000
  java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
    --output-dir "$(java_path "$capture_dir/lab-runs")" \
    --run-id "$failure_run" --topic "$failure_topic" \
    --bootstrap-servers localhost:29092 \
    --description "Observer and independent record-integrity integration"
)
java -jar "$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar" produce \
  --output-dir "$(java_path "$capture_dir/lab-runs")" \
  --run-id "$failure_run" \
  --count 200 \
  --payload-bytes 256
# The failure capture polls metadata while rg-00 kills and restarts a broker.
# On Windows Docker Desktop, the TCP SYN to a freshly-killed container does not
# receive an immediate RST; it sits in SYN_SENT through several retransmits
# (1s, 2s, 4s) before the kernel gives up. KafkaMetadataSnapshotCollector
# creates a fresh Admin client per observation, so each call must re-bootstrap.
# If the bootstrap picks the dead broker first, the SYN-retransmit delay eats
# most of the default 10s timeout before the client falls back to a live
# broker, and the subsequent describeTopics call can exceed the ceiling. The
# 30s timeout gives the client enough headroom to absorb the retry delay on
# Windows without changing behavior on Linux, where each call finishes in
# well under a second.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 200 --interval-ms 1000 --timeout-ms 30000 --deadline-ms 600000 --database ${capture_dir}/failure.db --report ${capture_dir}/failure.json" \
  > "$capture_dir/failure-capture.log" 2>&1 &
capture_pid=$!
sleep 2
failure_status=0
(
  cd "$lab_dir"
  bash scripts/rg-00-leader-failure.sh \
    "$failure_run" "$failure_topic" "$capture_dir/lab-runs"
) || failure_status=$?
capture_status=0
wait "$capture_pid" || capture_status=$?

if [[ "$failure_status" -ne 0 || "$capture_status" -ne 0 ]]; then
  echo "Controlled failure status: $failure_status" >&2
  echo "Recovery capture status: $capture_status" >&2
  echo "Recovery capture log:" >&2
  cat "$capture_dir/failure-capture.log" >&2
  if [[ "$failure_status" -ne 0 ]]; then
    echo "Controlled Lab leader failure did not complete." >&2
    exit "$failure_status"
  fi
  echo "RecoveryGuard capture process failed." >&2
  exit "$capture_status"
fi

test -s "$capture_dir/failure.db"
test -s "$capture_dir/failure.json"
jq -e '
  .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_VALIDATED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and ([.validation.checkEvaluations[] | select(.checkId == "METADATA_FINAL_LEADER_IN_ISR" and .outcome == "PASS")] | length) == 1
  and ([.timeline[] | select(.signal == "LEADER_CHANGED")] | length) >= 1
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED" and .outcome == "PASS")] | length) == 1
' "$capture_dir/failure.json" || {
    echo "RG-00 failure capture jq check failed. Report content:" >&2
    cat "$capture_dir/failure.json" >&2
    exit 1
}

echo "Repeatability and controlled leader-failure observation checks passed."

# Export independent record evidence from the Lab after the recovery capture.
record_report="$capture_dir/record-verification.json"
record_evidence="$capture_dir/record-integrity-evidence.json"
java -jar "$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar" verify \
  --output-dir "$(java_path "$capture_dir/lab-runs")" \
  --run-id "$failure_run" \
  --report "$(java_path "$record_report")" \
  --evidence-bundle "$(java_path "$record_evidence")" \
  --timeout-ms 60000
jq -e '
  .status == "PASS"
  and .confirmedWrites == 200
  and .preservedWrites == 200
  and .missingConfirmedWrites == 0
' "$record_report" || {
    echo "RG-00 record evidence verification jq check failed. Report content:" >&2
    cat "$record_report" >&2
    exit 1
}

# Run a fresh metadata capture and provide the Lab bundle as an external source.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/validated.db --report ${capture_dir}/validated-report.json --record-evidence ${record_evidence} --expected-run-id $(jq -r '.runId' "${record_evidence}")"

jq -e '
  .schemaVersion == 5
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
  and ([.validation.checkEvaluations[] | select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/validated-report.json" >/dev/null

echo "Independent record-integrity evidence was evaluated without product record reads."

# RG-06: repeat producer acknowledgement uncertainty five times.
# Each Lab run owns a unique topic and ledger. Product evaluates every separate bundle.
for attempt in 1 2 3 4 5; do
  rg06_run="observer-integration-rg06-${GITHUB_RUN_ID:-local}-${BASHPID}-${RANDOM}-${attempt}"
  rg06_topic="recoveryguard-observer-${rg06_run}"
  rg06_topics+=("$rg06_topic")
  rg06_output="$capture_dir/rg06/$attempt"
  mkdir -p "$rg06_output"

  (
    cd "$lab_dir"
    bash scripts/rg-06-ack-uncertainty.sh "$rg06_run" "$rg06_topic" "$rg06_output"
  )

  rg06_evidence="$rg06_output/reports/$rg06_run-evidence.json"
  rg06_lab_report="$rg06_output/reports/$rg06_run-verification.json"
  test -s "$rg06_evidence"
  test -s "$rg06_lab_report"

  jq -e '
    .status == "INCONCLUSIVE"
    and .scanComplete == true
    and .confirmedWrites == 1
    and .preservedWrites == 1
    and .missingConfirmedWrites == 0
    and .unknownOutcomesFound == 1
    and .unknownOutcomesMissing == 0
    and .contradictoryProducerOutcomes == 0
  ' "$rg06_lab_report" >/dev/null

  product_report="$capture_dir/rg06-$attempt-report.json"
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/rg06-$attempt.db --report ${product_report} --record-evidence ${rg06_evidence} --expected-run-id $(jq -r '.runId' "${rg06_evidence}")"

  jq -e '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .evidenceIntegrity == "VERIFIED"
    and .validation.verdict == "RECOVERY_NOT_OBSERVED"
    and .validation.dataIntegrityVerdict == "INCONCLUSIVE"
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED"
                and .outcome == "INCONCLUSIVE")] | length) == 1
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED") |
         .evidenceRefs[]? | select(startswith("record:"))] | length) >= 1
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED") |
         .limitations[]? | select(contains("Unknown producer outcomes"))] | length) >= 1
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$product_report" >/dev/null

  echo "RG-06 Product check ${attempt}/5 passed: Lab and Product both classify the unknown acknowledgement as INCONCLUSIVE."
done
echo "All five RG-06 runs were independently verified and evaluated by Product."

 
# RG-01: observe a follower outage and recovery while the Lab keeps producing.
# The product uses Admin API snapshots only. The Lab owns writes, fault injection,
# and the independent record-integrity evidence.
rg01_run="observer-integration-rg01-$(date -u +%Y%m%dT%H%M%SZ)-${BASHPID}-${RANDOM}"
rg01_topic="recoveryguard-observer-${rg01_run}"
rg01_output="$capture_dir/rg01-lab"
mkdir -p "$rg01_output"

(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create --topic "$rg01_topic" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=delete \
    --config retention.ms=3600000
  java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
    --output-dir "$(java_path "$rg01_output")" \
    --run-id "$rg01_run" --topic "$rg01_topic" \
    --bootstrap-servers localhost:29092 \
    --description "RG-01 product observation during sustained-load follower recovery"
)

mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 140 --interval-ms 500 --timeout-ms 30000 --database ${capture_dir}/rg01.db --report ${capture_dir}/rg01-report.json" \
  > "$capture_dir/rg01-capture.log" 2>&1 &
rg01_capture_pid=$!
sleep 2

rg01_lab_status=0
(
  cd "$lab_dir"
  RG01_RECORD_COUNT=10000 RG01_INTERVAL_MS=5 RG01_FAULT_HOLD_SECONDS=10 \
    bash scripts/rg-01-sustained-load.sh "$rg01_run" "$rg01_topic" "$rg01_output"
) || rg01_lab_status=$?

rg01_capture_status=0
wait "$rg01_capture_pid" || rg01_capture_status=$?
if [[ "$rg01_lab_status" -ne 0 || "$rg01_capture_status" -ne 0 ]]; then
  echo "RG-01 Lab status: $rg01_lab_status" >&2
  echo "RG-01 Product capture status: $rg01_capture_status" >&2
  cat "$capture_dir/rg01-capture.log" >&2
  exit 1
fi

jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_VALIDATED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and (.detectedSignalCounts.BROKER_UNAVAILABLE // 0) >= 1
  and (.detectedSignalCounts.BROKER_AVAILABLE // 0) >= 1
  and (.detectedSignalCounts.ISR_CHANGED // 0) >= 1
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/rg01-report.json" >/dev/null

rg01_evidence="$rg01_output/reports/$rg01_run-evidence.json"
test -s "$rg01_evidence"

# Evaluate the independent Lab record evidence in a separate bounded capture.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/rg01-validated.db --report ${capture_dir}/rg01-validated-report.json --record-evidence ${rg01_evidence} --expected-run-id $(jq -r '.runId' "${rg01_evidence}")"

jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED"
              and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/rg01-validated-report.json" || {
    echo "RG-01 validated capture jq check failed. Report content:" >&2
    cat "$capture_dir/rg01-validated-report.json" >&2
    exit 1
}

echo "RG-01 Product check passed: follower outage observed, ISR restored, and independent record evidence validated."

# RG-08 observes cluster-wide metadata. Earlier scenario topics can have leaders on
# the follower selected for this run. Remove those topics before the first sparse
# capture so unrelated leader changes cannot contaminate the observation window.
delete_lab_topic() {
  local topic="$1" topics
  (
    cd "$lab_dir"
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 --delete --topic "$topic"
  )
  for attempt in {1..40}; do
    if ! topics="$(
      cd "$lab_dir"
      MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka-1:19092 --list
    )"; then
      echo "Cannot check topic deletion: $topic" >&2
      return 1
    fi
    if ! grep -Fxq "$topic" <<< "$topics"; then
      return 0
    fi
    sleep 0.5
  done
  echo "Topic deletion did not complete: $topic" >&2
  return 1
}

echo "Isolating RG-08 from topics created by earlier scenarios."
delete_lab_topic "recoveryguard-observer-check"
if [[ -n "$failure_topic" ]]; then delete_lab_topic "$failure_topic"; fi
for topic in "${rg06_topics[@]}"; do delete_lab_topic "$topic"; done
if [[ -n "$rg01_topic" ]]; then delete_lab_topic "$rg01_topic"; fi

# RG-08: create a short follower outage entirely between two Product snapshots.
for attempt in 1 2 3 4 5; do
  rg08_run="observer-integration-rg08-${GITHUB_RUN_ID:-local}-${BASHPID}-${RANDOM}-${attempt}"
  rg08_topic="recoveryguard-observer-${rg08_run}"
  rg08_topics+=("$rg08_topic")
  rg08_output="$capture_dir/rg08/$attempt"
  mkdir -p "$rg08_output"
  rg08_db="$capture_dir/rg08-$attempt.db"
  rg08_report="$capture_dir/rg08-$attempt-report.json"
  rg08_capture_log="$capture_dir/rg08-$attempt-capture.log"

  (
    cd "$lab_dir"
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --create --topic "$rg08_topic" --partitions 1 --replication-factor 3 \
      --config min.insync.replicas=2 \
      --config cleanup.policy=delete \
      --config retention.ms=3600000
    java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
      --output-dir "$(java_path "$rg08_output")" \
      --run-id "$rg08_run" --topic "$rg08_topic" \
      --bootstrap-servers localhost:29092 \
      --description "RG-08 short follower outage inside Product observation gap, repetition $attempt"
  )

  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 3 --interval-ms 60000 --timeout-ms 30000 --database ${rg08_db} --report ${rg08_report}" \
    > "$rg08_capture_log" 2>&1 &
  rg08_capture_pid=$!

  rg08_lab_status=0
  (
    cd "$lab_dir"
    RG08_CAPTURE_DB="$rg08_db" \
    RG08_RECORD_COUNT=15000 \
    RG08_INTERVAL_MS=5 \
    RG08_OBSERVATION_INTERVAL_MS=60000 \
    RG08_MONITOR_INTERVAL_MS=100 \
    RG08_OUTAGE_HOLD_MS=750 \
      bash scripts/rg-08-observation-gap.sh "$rg08_run" "$rg08_topic" "$rg08_output"
  ) || rg08_lab_status=$?

  rg08_capture_status=0
  wait "$rg08_capture_pid" || rg08_capture_status=$?
  rg08_capture_pid=""
  if [[ "$rg08_lab_status" -ne 0 || "$rg08_capture_status" -ne 0 ]]; then
    echo "RG-08 repetition $attempt Lab status=$rg08_lab_status Product status=$rg08_capture_status" >&2
    cat "$rg08_capture_log" >&2
    exit 1
  fi

  rg08_lab_report="$rg08_output/reports/$rg08_run-verification.json"
  rg08_bundle="$rg08_output/reports/$rg08_run-evidence.json"
  rg08_scenario="$rg08_output/$rg08_run/scenario.json"
  test -s "$rg08_db" && test -s "$rg08_report" && test -s "$rg08_lab_report" \
    && test -s "$rg08_bundle" && test -s "$rg08_scenario"

  jq -e '
    .scenarioId == "RG-08"
    and .sparseBeforeEqualsAfter == true
    and .highFrequencySawIsrTwo == true
    and .highFrequencySawIsrThree == true
    and .confirmedWrites == 15000
    and .labVerifier.status == "PASS"
    and .labVerifier.missingConfirmedWrites == 0
  ' "$rg08_scenario" >/dev/null

  jq -e '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .observationCount == 3
    and .evidenceIntegrity == "VERIFIED"
    and .validation.verdict == "RECOVERY_NOT_OBSERVED"
    and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECOVERY_TRANSITION_OBSERVED"
                and .outcome == "NOT_OBSERVED")] | length) == 1
    and ([.timeline[] | select(.type != "SNAPSHOT")] | length) == 0
    and (.detectedSignalCounts.BROKER_UNAVAILABLE // 0) == 0
    and (.detectedSignalCounts.BROKER_AVAILABLE // 0) == 0
    and (.detectedSignalCounts.ISR_CHANGED // 0) == 0
    and (.detectedSignalCounts.LEADER_CHANGED // 0) == 0
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$rg08_report" || {
    echo "RG-08 Product check $attempt/5 jq check failed. Report content:" >&2
    cat "$rg08_report" >&2
    exit 1
  }

  echo "RG-08 Product check $attempt/5 passed: Lab saw ISR 3->2->3; Product saw no transition between sparse snapshots."
  delete_lab_topic "$rg08_topic"
done
echo "All five RG-08 Lab/Product comparisons passed."
 <<< "$snapshot_output" | cut -d= -f2)"
if [[ -z "$feature_epoch" ]] || ! grep -Fxq 'feature.metadata.status=COLLECTED' <<< "$snapshot_output"; then
  echo "Feature metadata preflight is unavailable; cannot establish a stable baseline." >&2
  exit 1
fi

feature_epoch_stable=0
for warmup in {1..30}; do
  sleep 2
  warmup_output="$(
    mvn --batch-mode --no-transfer-progress -q \
      -DskipTests exec:java \
      -Dexec.mainClass=com.recoveryguard.observer.MetadataSnapshotMain \
      "-Dexec.args=--bootstrap-server ${bootstrap_servers}"
  )"
  next_feature_epoch="$(grep -E '^feature.metadata.finalized.epoch=[0-9]+grep -Eq '^cluster.id=.+$' <<< "$snapshot_output"
grep -Eq '^observed.at=.+$' <<< "$snapshot_output"

grep -Fxq 'broker.count=3' <<< "$snapshot_output"
snapshot_fixture_partition_count="$(grep -c '^partition.topic=recoveryguard-observer-check ' <<< "$snapshot_output" || true)"
if [[ "$snapshot_fixture_partition_count" -ne 3 ]]; then
  echo "Expected 3 partitions for recoveryguard-observer-check; found $snapshot_fixture_partition_count." >&2
  exit 1
fi
for partition_id in 0 1 2; do
  grep -Eq "^partition.topic=recoveryguard-observer-check id=${partition_id} leader=[123] replicas=[123,]+ isr=[123,]+$" <<< "$snapshot_output"
done

echo "Cluster, topic/partition, topic config, and full snapshot Lab checks passed."

# Exercise the complete product capture path against Lab. The database and report
# stay in the runner's temporary directory; no Lab code or ground truth is imported.
capture_dir="${RECOVERYGUARD_EVIDENCE_DIR:-$(mktemp -d)}"
mkdir -p "$capture_dir"
# The Lab CLI requires its output directory to exist before run creation.
mkdir -p "$capture_dir/lab-runs"
failure_topic=""
rg06_topics=()
rg01_topic=""
rg08_topics=()
rg08_capture_pid=""
cleanup_integration() {
  local exit_code=$?
  if [[ -n "$failure_topic" ]]; then
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$failure_topic") >/dev/null 2>&1 || true
  fi
  for topic in "${rg06_topics[@]}"; do
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$topic") >/dev/null 2>&1 || true
  done
  if [[ -n "$rg01_topic" ]]; then
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$rg01_topic") >/dev/null 2>&1 || true
  fi
  if [[ -n "$rg08_capture_pid" ]] && kill -0 "$rg08_capture_pid" 2>/dev/null; then
    kill "$rg08_capture_pid" 2>/dev/null || true
    wait "$rg08_capture_pid" 2>/dev/null || true
  fi
  for topic in "${rg08_topics[@]}"; do
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 \
      --delete --topic "$topic") >/dev/null 2>&1 || true
  done
  if [[ "${RECOVERYGUARD_KEEP_EVIDENCE:-0}" != "1" ]]; then
    rm -rf "$capture_dir"
  else
    echo "Evidence retained at $capture_dir"
  fi
  exit "$exit_code"
}
trap cleanup_integration EXIT
capture_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/evidence.db --report ${capture_dir}/report.json"
)"
printf '%s\n' "$capture_output"
test -s "$capture_dir/evidence.db"
test -s "$capture_dir/report.json"
jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .observationCount == 3
  and .timelineEntryCount >= 3
  and .pollAttemptCount == 3
  and .pollAttemptStatusCounts.COMPLETE == 3
  and (.observationGapFindings | length) == 0
  and .evidenceIntegrity == "VERIFIED"
  and .observerHealth == "HEALTHY"
  and .kafkaHealth == "NOT_ASSESSED"
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and ([.validation.checkEvaluations[] | select(.checkId == "METADATA_FINAL_LEADER_IN_ISR" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
  and (.timeline | length) == .timelineEntryCount
' "$capture_dir/report.json" >/dev/null

# Healthy snapshots do not prove that a recovery transition was observed.
jq -e '
  .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED"
              and .outcome == "NOT_OBSERVED")] | length) == 1
  and (.validation.notObservedCheckIds | index("RECOVERY_TRANSITION_OBSERVED")) != null
' "$capture_dir/report.json" >/dev/null

echo "Recovery capture, SQLite persistence, integrity verification, and report checks passed."

# Repeat a stable capture. Compare the stable projection, not UUIDs or timestamps.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/repeat.db --report ${capture_dir}/repeat.json"
jq -S '{
  clusterId,
  observationCount,
  timelineEntryCount,
  initialBrokerCount,
  finalBrokerCount,
  initialPartitionCount,
  finalPartitionCount,
  detectedSignalCounts,
  timeline: [.timeline[] | {
    type, signal, observedBrokerIds, affectedBrokerIds, affectedPartitions
  }]
}' "$capture_dir/report.json" > "$capture_dir/first-stable.json"
jq -S '{
  clusterId,
  observationCount,
  timelineEntryCount,
  initialBrokerCount,
  finalBrokerCount,
  initialPartitionCount,
  finalPartitionCount,
  detectedSignalCounts,
  timeline: [.timeline[] | {
    type, signal, observedBrokerIds, affectedBrokerIds, affectedPartitions
  }]
}' "$capture_dir/repeat.json" > "$capture_dir/second-stable.json"
cmp "$capture_dir/first-stable.json" "$capture_dir/second-stable.json"

# The scenario stops broker 1. Recovery capture must bootstrap through the
# remaining brokers so that it can continue observing during that failure.
failure_bootstrap_servers="${KAFKA_FAILURE_BOOTSTRAP_SERVERS:-localhost:29092,localhost:39092,localhost:49092}"

# Run a controlled leader failure while RecoveryGuard polls metadata.
 # Unique run and topic names isolate parallel runs and interrupted prior runs.
failure_run="observer-integration-$(date -u +%Y%m%dT%H%M%SZ)-$$-${RANDOM}"
failure_topic="recoveryguard-observer-${failure_run}"
(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create \
    --topic "$failure_topic" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=delete \
    --config retention.ms=86400000
  java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
    --output-dir "$(java_path "$capture_dir/lab-runs")" \
    --run-id "$failure_run" --topic "$failure_topic" \
    --bootstrap-servers localhost:29092 \
    --description "Observer and independent record-integrity integration"
)
java -jar "$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar" produce \
  --output-dir "$(java_path "$capture_dir/lab-runs")" \
  --run-id "$failure_run" \
  --count 200 \
  --payload-bytes 256
# The failure capture polls metadata while rg-00 kills and restarts a broker.
# On Windows Docker Desktop, the TCP SYN to a freshly-killed container does not
# receive an immediate RST; it sits in SYN_SENT through several retransmits
# (1s, 2s, 4s) before the kernel gives up. KafkaMetadataSnapshotCollector
# creates a fresh Admin client per observation, so each call must re-bootstrap.
# If the bootstrap picks the dead broker first, the SYN-retransmit delay eats
# most of the default 10s timeout before the client falls back to a live
# broker, and the subsequent describeTopics call can exceed the ceiling. The
# 30s timeout gives the client enough headroom to absorb the retry delay on
# Windows without changing behavior on Linux, where each call finishes in
# well under a second.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 200 --interval-ms 1000 --timeout-ms 30000 --deadline-ms 600000 --database ${capture_dir}/failure.db --report ${capture_dir}/failure.json" \
  > "$capture_dir/failure-capture.log" 2>&1 &
capture_pid=$!
sleep 2
failure_status=0
(
  cd "$lab_dir"
  bash scripts/rg-00-leader-failure.sh \
    "$failure_run" "$failure_topic" "$capture_dir/lab-runs"
) || failure_status=$?
capture_status=0
wait "$capture_pid" || capture_status=$?

if [[ "$failure_status" -ne 0 || "$capture_status" -ne 0 ]]; then
  echo "Controlled failure status: $failure_status" >&2
  echo "Recovery capture status: $capture_status" >&2
  echo "Recovery capture log:" >&2
  cat "$capture_dir/failure-capture.log" >&2
  if [[ "$failure_status" -ne 0 ]]; then
    echo "Controlled Lab leader failure did not complete." >&2
    exit "$failure_status"
  fi
  echo "RecoveryGuard capture process failed." >&2
  exit "$capture_status"
fi

test -s "$capture_dir/failure.db"
test -s "$capture_dir/failure.json"
jq -e '
  .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_VALIDATED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and ([.validation.checkEvaluations[] | select(.checkId == "METADATA_FINAL_LEADER_IN_ISR" and .outcome == "PASS")] | length) == 1
  and ([.timeline[] | select(.signal == "LEADER_CHANGED")] | length) >= 1
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED" and .outcome == "PASS")] | length) == 1
' "$capture_dir/failure.json" || {
    echo "RG-00 failure capture jq check failed. Report content:" >&2
    cat "$capture_dir/failure.json" >&2
    exit 1
}

echo "Repeatability and controlled leader-failure observation checks passed."

# Export independent record evidence from the Lab after the recovery capture.
record_report="$capture_dir/record-verification.json"
record_evidence="$capture_dir/record-integrity-evidence.json"
java -jar "$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar" verify \
  --output-dir "$(java_path "$capture_dir/lab-runs")" \
  --run-id "$failure_run" \
  --report "$(java_path "$record_report")" \
  --evidence-bundle "$(java_path "$record_evidence")" \
  --timeout-ms 60000
jq -e '
  .status == "PASS"
  and .confirmedWrites == 200
  and .preservedWrites == 200
  and .missingConfirmedWrites == 0
' "$record_report" || {
    echo "RG-00 record evidence verification jq check failed. Report content:" >&2
    cat "$record_report" >&2
    exit 1
}

# Run a fresh metadata capture and provide the Lab bundle as an external source.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/validated.db --report ${capture_dir}/validated-report.json --record-evidence ${record_evidence} --expected-run-id $(jq -r '.runId' "${record_evidence}")"

jq -e '
  .schemaVersion == 5
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
  and ([.validation.checkEvaluations[] | select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/validated-report.json" >/dev/null

echo "Independent record-integrity evidence was evaluated without product record reads."

# RG-06: repeat producer acknowledgement uncertainty five times.
# Each Lab run owns a unique topic and ledger. Product evaluates every separate bundle.
for attempt in 1 2 3 4 5; do
  rg06_run="observer-integration-rg06-${GITHUB_RUN_ID:-local}-${BASHPID}-${RANDOM}-${attempt}"
  rg06_topic="recoveryguard-observer-${rg06_run}"
  rg06_topics+=("$rg06_topic")
  rg06_output="$capture_dir/rg06/$attempt"
  mkdir -p "$rg06_output"

  (
    cd "$lab_dir"
    bash scripts/rg-06-ack-uncertainty.sh "$rg06_run" "$rg06_topic" "$rg06_output"
  )

  rg06_evidence="$rg06_output/reports/$rg06_run-evidence.json"
  rg06_lab_report="$rg06_output/reports/$rg06_run-verification.json"
  test -s "$rg06_evidence"
  test -s "$rg06_lab_report"

  jq -e '
    .status == "INCONCLUSIVE"
    and .scanComplete == true
    and .confirmedWrites == 1
    and .preservedWrites == 1
    and .missingConfirmedWrites == 0
    and .unknownOutcomesFound == 1
    and .unknownOutcomesMissing == 0
    and .contradictoryProducerOutcomes == 0
  ' "$rg06_lab_report" >/dev/null

  product_report="$capture_dir/rg06-$attempt-report.json"
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/rg06-$attempt.db --report ${product_report} --record-evidence ${rg06_evidence} --expected-run-id $(jq -r '.runId' "${rg06_evidence}")"

  jq -e '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .evidenceIntegrity == "VERIFIED"
    and .validation.verdict == "RECOVERY_NOT_OBSERVED"
    and .validation.dataIntegrityVerdict == "INCONCLUSIVE"
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED"
                and .outcome == "INCONCLUSIVE")] | length) == 1
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED") |
         .evidenceRefs[]? | select(startswith("record:"))] | length) >= 1
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED") |
         .limitations[]? | select(contains("Unknown producer outcomes"))] | length) >= 1
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$product_report" >/dev/null

  echo "RG-06 Product check ${attempt}/5 passed: Lab and Product both classify the unknown acknowledgement as INCONCLUSIVE."
done
echo "All five RG-06 runs were independently verified and evaluated by Product."

 
# RG-01: observe a follower outage and recovery while the Lab keeps producing.
# The product uses Admin API snapshots only. The Lab owns writes, fault injection,
# and the independent record-integrity evidence.
rg01_run="observer-integration-rg01-$(date -u +%Y%m%dT%H%M%SZ)-${BASHPID}-${RANDOM}"
rg01_topic="recoveryguard-observer-${rg01_run}"
rg01_output="$capture_dir/rg01-lab"
mkdir -p "$rg01_output"

(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create --topic "$rg01_topic" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=delete \
    --config retention.ms=3600000
  java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
    --output-dir "$(java_path "$rg01_output")" \
    --run-id "$rg01_run" --topic "$rg01_topic" \
    --bootstrap-servers localhost:29092 \
    --description "RG-01 product observation during sustained-load follower recovery"
)

mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 140 --interval-ms 500 --timeout-ms 30000 --database ${capture_dir}/rg01.db --report ${capture_dir}/rg01-report.json" \
  > "$capture_dir/rg01-capture.log" 2>&1 &
rg01_capture_pid=$!
sleep 2

rg01_lab_status=0
(
  cd "$lab_dir"
  RG01_RECORD_COUNT=10000 RG01_INTERVAL_MS=5 RG01_FAULT_HOLD_SECONDS=10 \
    bash scripts/rg-01-sustained-load.sh "$rg01_run" "$rg01_topic" "$rg01_output"
) || rg01_lab_status=$?

rg01_capture_status=0
wait "$rg01_capture_pid" || rg01_capture_status=$?
if [[ "$rg01_lab_status" -ne 0 || "$rg01_capture_status" -ne 0 ]]; then
  echo "RG-01 Lab status: $rg01_lab_status" >&2
  echo "RG-01 Product capture status: $rg01_capture_status" >&2
  cat "$capture_dir/rg01-capture.log" >&2
  exit 1
fi

jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_VALIDATED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and (.detectedSignalCounts.BROKER_UNAVAILABLE // 0) >= 1
  and (.detectedSignalCounts.BROKER_AVAILABLE // 0) >= 1
  and (.detectedSignalCounts.ISR_CHANGED // 0) >= 1
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/rg01-report.json" >/dev/null

rg01_evidence="$rg01_output/reports/$rg01_run-evidence.json"
test -s "$rg01_evidence"

# Evaluate the independent Lab record evidence in a separate bounded capture.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/rg01-validated.db --report ${capture_dir}/rg01-validated-report.json --record-evidence ${rg01_evidence} --expected-run-id $(jq -r '.runId' "${rg01_evidence}")"

jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED"
              and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/rg01-validated-report.json" || {
    echo "RG-01 validated capture jq check failed. Report content:" >&2
    cat "$capture_dir/rg01-validated-report.json" >&2
    exit 1
}

echo "RG-01 Product check passed: follower outage observed, ISR restored, and independent record evidence validated."

# RG-08 observes cluster-wide metadata. Earlier scenario topics can have leaders on
# the follower selected for this run. Remove those topics before the first sparse
# capture so unrelated leader changes cannot contaminate the observation window.
delete_lab_topic() {
  local topic="$1" topics
  (
    cd "$lab_dir"
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 --delete --topic "$topic"
  )
  for attempt in {1..40}; do
    if ! topics="$(
      cd "$lab_dir"
      MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka-1:19092 --list
    )"; then
      echo "Cannot check topic deletion: $topic" >&2
      return 1
    fi
    if ! grep -Fxq "$topic" <<< "$topics"; then
      return 0
    fi
    sleep 0.5
  done
  echo "Topic deletion did not complete: $topic" >&2
  return 1
}

echo "Isolating RG-08 from topics created by earlier scenarios."
delete_lab_topic "recoveryguard-observer-check"
if [[ -n "$failure_topic" ]]; then delete_lab_topic "$failure_topic"; fi
for topic in "${rg06_topics[@]}"; do delete_lab_topic "$topic"; done
if [[ -n "$rg01_topic" ]]; then delete_lab_topic "$rg01_topic"; fi

# RG-08: create a short follower outage entirely between two Product snapshots.
for attempt in 1 2 3 4 5; do
  rg08_run="observer-integration-rg08-${GITHUB_RUN_ID:-local}-${BASHPID}-${RANDOM}-${attempt}"
  rg08_topic="recoveryguard-observer-${rg08_run}"
  rg08_topics+=("$rg08_topic")
  rg08_output="$capture_dir/rg08/$attempt"
  mkdir -p "$rg08_output"
  rg08_db="$capture_dir/rg08-$attempt.db"
  rg08_report="$capture_dir/rg08-$attempt-report.json"
  rg08_capture_log="$capture_dir/rg08-$attempt-capture.log"

  (
    cd "$lab_dir"
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --create --topic "$rg08_topic" --partitions 1 --replication-factor 3 \
      --config min.insync.replicas=2 \
      --config cleanup.policy=delete \
      --config retention.ms=3600000
    java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
      --output-dir "$(java_path "$rg08_output")" \
      --run-id "$rg08_run" --topic "$rg08_topic" \
      --bootstrap-servers localhost:29092 \
      --description "RG-08 short follower outage inside Product observation gap, repetition $attempt"
  )

  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 3 --interval-ms 60000 --timeout-ms 30000 --database ${rg08_db} --report ${rg08_report}" \
    > "$rg08_capture_log" 2>&1 &
  rg08_capture_pid=$!

  rg08_lab_status=0
  (
    cd "$lab_dir"
    RG08_CAPTURE_DB="$rg08_db" \
    RG08_RECORD_COUNT=15000 \
    RG08_INTERVAL_MS=5 \
    RG08_OBSERVATION_INTERVAL_MS=60000 \
    RG08_MONITOR_INTERVAL_MS=100 \
    RG08_OUTAGE_HOLD_MS=750 \
      bash scripts/rg-08-observation-gap.sh "$rg08_run" "$rg08_topic" "$rg08_output"
  ) || rg08_lab_status=$?

  rg08_capture_status=0
  wait "$rg08_capture_pid" || rg08_capture_status=$?
  rg08_capture_pid=""
  if [[ "$rg08_lab_status" -ne 0 || "$rg08_capture_status" -ne 0 ]]; then
    echo "RG-08 repetition $attempt Lab status=$rg08_lab_status Product status=$rg08_capture_status" >&2
    cat "$rg08_capture_log" >&2
    exit 1
  fi

  rg08_lab_report="$rg08_output/reports/$rg08_run-verification.json"
  rg08_bundle="$rg08_output/reports/$rg08_run-evidence.json"
  rg08_scenario="$rg08_output/$rg08_run/scenario.json"
  test -s "$rg08_db" && test -s "$rg08_report" && test -s "$rg08_lab_report" \
    && test -s "$rg08_bundle" && test -s "$rg08_scenario"

  jq -e '
    .scenarioId == "RG-08"
    and .sparseBeforeEqualsAfter == true
    and .highFrequencySawIsrTwo == true
    and .highFrequencySawIsrThree == true
    and .confirmedWrites == 15000
    and .labVerifier.status == "PASS"
    and .labVerifier.missingConfirmedWrites == 0
  ' "$rg08_scenario" >/dev/null

  jq -e '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .observationCount == 3
    and .evidenceIntegrity == "VERIFIED"
    and .validation.verdict == "RECOVERY_NOT_OBSERVED"
    and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECOVERY_TRANSITION_OBSERVED"
                and .outcome == "NOT_OBSERVED")] | length) == 1
    and ([.timeline[] | select(.type != "SNAPSHOT")] | length) == 0
    and (.detectedSignalCounts.BROKER_UNAVAILABLE // 0) == 0
    and (.detectedSignalCounts.BROKER_AVAILABLE // 0) == 0
    and (.detectedSignalCounts.ISR_CHANGED // 0) == 0
    and (.detectedSignalCounts.LEADER_CHANGED // 0) == 0
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$rg08_report" || {
    echo "RG-08 Product check $attempt/5 jq check failed. Report content:" >&2
    cat "$rg08_report" >&2
    exit 1
  }

  echo "RG-08 Product check $attempt/5 passed: Lab saw ISR 3->2->3; Product saw no transition between sparse snapshots."
  delete_lab_topic "$rg08_topic"
done
echo "All five RG-08 Lab/Product comparisons passed."
 <<< "$warmup_output" | cut -d= -f2)"
  if [[ -z "$next_feature_epoch" ]] || ! grep -Fxq 'feature.metadata.status=COLLECTED' <<< "$warmup_output"; then
    feature_epoch=""
    continue
  fi
  if [[ -n "$feature_epoch" && "$next_feature_epoch" == "$feature_epoch" ]]; then
    feature_epoch_stable=1
    snapshot_output="$warmup_output"
    break
  fi
  if [[ -n "$feature_epoch" ]]; then
    echo "Kafka finalized feature epoch changed during startup: ${feature_epoch} -> ${next_feature_epoch}; waiting for stability."
  fi
  feature_epoch="$next_feature_epoch"
  snapshot_output="$warmup_output"
done

if [[ "$feature_epoch_stable" -ne 1 ]]; then
  echo "Kafka feature metadata did not reach a stable finalized epoch within 60 seconds." >&2
  exit 1
fi
echo "Feature metadata baseline is stable at finalized epoch ${feature_epoch}."
grep -Eq '^cluster.id=.+$' <<< "$snapshot_output"
grep -Eq '^observed.at=.+$' <<< "$snapshot_output"

grep -Fxq 'broker.count=3' <<< "$snapshot_output"
snapshot_fixture_partition_count="$(grep -c '^partition.topic=recoveryguard-observer-check ' <<< "$snapshot_output" || true)"
if [[ "$snapshot_fixture_partition_count" -ne 3 ]]; then
  echo "Expected 3 partitions for recoveryguard-observer-check; found $snapshot_fixture_partition_count." >&2
  exit 1
fi
for partition_id in 0 1 2; do
  grep -Eq "^partition.topic=recoveryguard-observer-check id=${partition_id} leader=[123] replicas=[123,]+ isr=[123,]+$" <<< "$snapshot_output"
done

echo "Cluster, topic/partition, topic config, and full snapshot Lab checks passed."

# Exercise the complete product capture path against Lab. The database and report
# stay in the runner's temporary directory; no Lab code or ground truth is imported.
capture_dir="${RECOVERYGUARD_EVIDENCE_DIR:-$(mktemp -d)}"
mkdir -p "$capture_dir"
# The Lab CLI requires its output directory to exist before run creation.
mkdir -p "$capture_dir/lab-runs"
failure_topic=""
rg06_topics=()
rg01_topic=""
rg08_topics=()
rg08_capture_pid=""
cleanup_integration() {
  local exit_code=$?
  if [[ -n "$failure_topic" ]]; then
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$failure_topic") >/dev/null 2>&1 || true
  fi
  for topic in "${rg06_topics[@]}"; do
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$topic") >/dev/null 2>&1 || true
  done
  if [[ -n "$rg01_topic" ]]; then
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --delete --topic "$rg01_topic") >/dev/null 2>&1 || true
  fi
  if [[ -n "$rg08_capture_pid" ]] && kill -0 "$rg08_capture_pid" 2>/dev/null; then
    kill "$rg08_capture_pid" 2>/dev/null || true
    wait "$rg08_capture_pid" 2>/dev/null || true
  fi
  for topic in "${rg08_topics[@]}"; do
    (cd "$lab_dir" && MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 \
      --delete --topic "$topic") >/dev/null 2>&1 || true
  done
  if [[ "${RECOVERYGUARD_KEEP_EVIDENCE:-0}" != "1" ]]; then
    rm -rf "$capture_dir"
  else
    echo "Evidence retained at $capture_dir"
  fi
  exit "$exit_code"
}
trap cleanup_integration EXIT
capture_output="$(
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/evidence.db --report ${capture_dir}/report.json"
)"
printf '%s\n' "$capture_output"
test -s "$capture_dir/evidence.db"
test -s "$capture_dir/report.json"
jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .observationCount == 3
  and .timelineEntryCount >= 3
  and .pollAttemptCount == 3
  and .pollAttemptStatusCounts.COMPLETE == 3
  and (.observationGapFindings | length) == 0
  and .evidenceIntegrity == "VERIFIED"
  and .observerHealth == "HEALTHY"
  and .kafkaHealth == "NOT_ASSESSED"
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and ([.validation.checkEvaluations[] | select(.checkId == "METADATA_FINAL_LEADER_IN_ISR" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
  and (.timeline | length) == .timelineEntryCount
' "$capture_dir/report.json" >/dev/null

# Healthy snapshots do not prove that a recovery transition was observed.
jq -e '
  .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED"
              and .outcome == "NOT_OBSERVED")] | length) == 1
  and (.validation.notObservedCheckIds | index("RECOVERY_TRANSITION_OBSERVED")) != null
' "$capture_dir/report.json" >/dev/null

echo "Recovery capture, SQLite persistence, integrity verification, and report checks passed."

# Repeat a stable capture. Compare the stable projection, not UUIDs or timestamps.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/repeat.db --report ${capture_dir}/repeat.json"
jq -S '{
  clusterId,
  observationCount,
  timelineEntryCount,
  initialBrokerCount,
  finalBrokerCount,
  initialPartitionCount,
  finalPartitionCount,
  detectedSignalCounts,
  timeline: [.timeline[] | {
    type, signal, observedBrokerIds, affectedBrokerIds, affectedPartitions
  }]
}' "$capture_dir/report.json" > "$capture_dir/first-stable.json"
jq -S '{
  clusterId,
  observationCount,
  timelineEntryCount,
  initialBrokerCount,
  finalBrokerCount,
  initialPartitionCount,
  finalPartitionCount,
  detectedSignalCounts,
  timeline: [.timeline[] | {
    type, signal, observedBrokerIds, affectedBrokerIds, affectedPartitions
  }]
}' "$capture_dir/repeat.json" > "$capture_dir/second-stable.json"
cmp "$capture_dir/first-stable.json" "$capture_dir/second-stable.json"

# The scenario stops broker 1. Recovery capture must bootstrap through the
# remaining brokers so that it can continue observing during that failure.
failure_bootstrap_servers="${KAFKA_FAILURE_BOOTSTRAP_SERVERS:-localhost:29092,localhost:39092,localhost:49092}"

# Run a controlled leader failure while RecoveryGuard polls metadata.
 # Unique run and topic names isolate parallel runs and interrupted prior runs.
failure_run="observer-integration-$(date -u +%Y%m%dT%H%M%SZ)-$$-${RANDOM}"
failure_topic="recoveryguard-observer-${failure_run}"
(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create \
    --topic "$failure_topic" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=delete \
    --config retention.ms=86400000
  java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
    --output-dir "$(java_path "$capture_dir/lab-runs")" \
    --run-id "$failure_run" --topic "$failure_topic" \
    --bootstrap-servers localhost:29092 \
    --description "Observer and independent record-integrity integration"
)
java -jar "$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar" produce \
  --output-dir "$(java_path "$capture_dir/lab-runs")" \
  --run-id "$failure_run" \
  --count 200 \
  --payload-bytes 256
# The failure capture polls metadata while rg-00 kills and restarts a broker.
# On Windows Docker Desktop, the TCP SYN to a freshly-killed container does not
# receive an immediate RST; it sits in SYN_SENT through several retransmits
# (1s, 2s, 4s) before the kernel gives up. KafkaMetadataSnapshotCollector
# creates a fresh Admin client per observation, so each call must re-bootstrap.
# If the bootstrap picks the dead broker first, the SYN-retransmit delay eats
# most of the default 10s timeout before the client falls back to a live
# broker, and the subsequent describeTopics call can exceed the ceiling. The
# 30s timeout gives the client enough headroom to absorb the retry delay on
# Windows without changing behavior on Linux, where each call finishes in
# well under a second.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 200 --interval-ms 1000 --timeout-ms 30000 --deadline-ms 600000 --database ${capture_dir}/failure.db --report ${capture_dir}/failure.json" \
  > "$capture_dir/failure-capture.log" 2>&1 &
capture_pid=$!
sleep 2
failure_status=0
(
  cd "$lab_dir"
  bash scripts/rg-00-leader-failure.sh \
    "$failure_run" "$failure_topic" "$capture_dir/lab-runs"
) || failure_status=$?
capture_status=0
wait "$capture_pid" || capture_status=$?

if [[ "$failure_status" -ne 0 || "$capture_status" -ne 0 ]]; then
  echo "Controlled failure status: $failure_status" >&2
  echo "Recovery capture status: $capture_status" >&2
  echo "Recovery capture log:" >&2
  cat "$capture_dir/failure-capture.log" >&2
  if [[ "$failure_status" -ne 0 ]]; then
    echo "Controlled Lab leader failure did not complete." >&2
    exit "$failure_status"
  fi
  echo "RecoveryGuard capture process failed." >&2
  exit "$capture_status"
fi

test -s "$capture_dir/failure.db"
test -s "$capture_dir/failure.json"
jq -e '
  .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_VALIDATED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and ([.validation.checkEvaluations[] | select(.checkId == "METADATA_FINAL_LEADER_IN_ISR" and .outcome == "PASS")] | length) == 1
  and ([.timeline[] | select(.signal == "LEADER_CHANGED")] | length) >= 1
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED" and .outcome == "PASS")] | length) == 1
' "$capture_dir/failure.json" || {
    echo "RG-00 failure capture jq check failed. Report content:" >&2
    cat "$capture_dir/failure.json" >&2
    exit 1
}

echo "Repeatability and controlled leader-failure observation checks passed."

# Export independent record evidence from the Lab after the recovery capture.
record_report="$capture_dir/record-verification.json"
record_evidence="$capture_dir/record-integrity-evidence.json"
java -jar "$lab_dir/ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar" verify \
  --output-dir "$(java_path "$capture_dir/lab-runs")" \
  --run-id "$failure_run" \
  --report "$(java_path "$record_report")" \
  --evidence-bundle "$(java_path "$record_evidence")" \
  --timeout-ms 60000
jq -e '
  .status == "PASS"
  and .confirmedWrites == 200
  and .preservedWrites == 200
  and .missingConfirmedWrites == 0
' "$record_report" || {
    echo "RG-00 record evidence verification jq check failed. Report content:" >&2
    cat "$record_report" >&2
    exit 1
}

# Run a fresh metadata capture and provide the Lab bundle as an external source.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/validated.db --report ${capture_dir}/validated-report.json --record-evidence ${record_evidence} --expected-run-id $(jq -r '.runId' "${record_evidence}")"

jq -e '
  .schemaVersion == 5
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
  and ([.validation.checkEvaluations[] | select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/validated-report.json" >/dev/null

echo "Independent record-integrity evidence was evaluated without product record reads."

# RG-06: repeat producer acknowledgement uncertainty five times.
# Each Lab run owns a unique topic and ledger. Product evaluates every separate bundle.
for attempt in 1 2 3 4 5; do
  rg06_run="observer-integration-rg06-${GITHUB_RUN_ID:-local}-${BASHPID}-${RANDOM}-${attempt}"
  rg06_topic="recoveryguard-observer-${rg06_run}"
  rg06_topics+=("$rg06_topic")
  rg06_output="$capture_dir/rg06/$attempt"
  mkdir -p "$rg06_output"

  (
    cd "$lab_dir"
    bash scripts/rg-06-ack-uncertainty.sh "$rg06_run" "$rg06_topic" "$rg06_output"
  )

  rg06_evidence="$rg06_output/reports/$rg06_run-evidence.json"
  rg06_lab_report="$rg06_output/reports/$rg06_run-verification.json"
  test -s "$rg06_evidence"
  test -s "$rg06_lab_report"

  jq -e '
    .status == "INCONCLUSIVE"
    and .scanComplete == true
    and .confirmedWrites == 1
    and .preservedWrites == 1
    and .missingConfirmedWrites == 0
    and .unknownOutcomesFound == 1
    and .unknownOutcomesMissing == 0
    and .contradictoryProducerOutcomes == 0
  ' "$rg06_lab_report" >/dev/null

  product_report="$capture_dir/rg06-$attempt-report.json"
  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/rg06-$attempt.db --report ${product_report} --record-evidence ${rg06_evidence} --expected-run-id $(jq -r '.runId' "${rg06_evidence}")"

  jq -e '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .evidenceIntegrity == "VERIFIED"
    and .validation.verdict == "RECOVERY_NOT_OBSERVED"
    and .validation.dataIntegrityVerdict == "INCONCLUSIVE"
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED"
                and .outcome == "INCONCLUSIVE")] | length) == 1
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED") |
         .evidenceRefs[]? | select(startswith("record:"))] | length) >= 1
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED") |
         .limitations[]? | select(contains("Unknown producer outcomes"))] | length) >= 1
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$product_report" >/dev/null

  echo "RG-06 Product check ${attempt}/5 passed: Lab and Product both classify the unknown acknowledgement as INCONCLUSIVE."
done
echo "All five RG-06 runs were independently verified and evaluated by Product."

 
# RG-01: observe a follower outage and recovery while the Lab keeps producing.
# The product uses Admin API snapshots only. The Lab owns writes, fault injection,
# and the independent record-integrity evidence.
rg01_run="observer-integration-rg01-$(date -u +%Y%m%dT%H%M%SZ)-${BASHPID}-${RANDOM}"
rg01_topic="recoveryguard-observer-${rg01_run}"
rg01_output="$capture_dir/rg01-lab"
mkdir -p "$rg01_output"

(
  cd "$lab_dir"
  MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create --topic "$rg01_topic" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=delete \
    --config retention.ms=3600000
  java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
    --output-dir "$(java_path "$rg01_output")" \
    --run-id "$rg01_run" --topic "$rg01_topic" \
    --bootstrap-servers localhost:29092 \
    --description "RG-01 product observation during sustained-load follower recovery"
)

mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 140 --interval-ms 500 --timeout-ms 30000 --database ${capture_dir}/rg01.db --report ${capture_dir}/rg01-report.json" \
  > "$capture_dir/rg01-capture.log" 2>&1 &
rg01_capture_pid=$!
sleep 2

rg01_lab_status=0
(
  cd "$lab_dir"
  RG01_RECORD_COUNT=10000 RG01_INTERVAL_MS=5 RG01_FAULT_HOLD_SECONDS=10 \
    bash scripts/rg-01-sustained-load.sh "$rg01_run" "$rg01_topic" "$rg01_output"
) || rg01_lab_status=$?

rg01_capture_status=0
wait "$rg01_capture_pid" || rg01_capture_status=$?
if [[ "$rg01_lab_status" -ne 0 || "$rg01_capture_status" -ne 0 ]]; then
  echo "RG-01 Lab status: $rg01_lab_status" >&2
  echo "RG-01 Product capture status: $rg01_capture_status" >&2
  cat "$capture_dir/rg01-capture.log" >&2
  exit 1
fi

jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_VALIDATED"
  and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
  and (.detectedSignalCounts.BROKER_UNAVAILABLE // 0) >= 1
  and (.detectedSignalCounts.BROKER_AVAILABLE // 0) >= 1
  and (.detectedSignalCounts.ISR_CHANGED // 0) >= 1
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECOVERY_TRANSITION_OBSERVED" and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/rg01-report.json" >/dev/null

rg01_evidence="$rg01_output/reports/$rg01_run-evidence.json"
test -s "$rg01_evidence"

# Evaluate the independent Lab record evidence in a separate bounded capture.
mvn --batch-mode --no-transfer-progress -q \
  -DskipTests exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  "-Dexec.args=--bootstrap-server ${bootstrap_servers} --observations 3 --interval-ms 100 --database ${capture_dir}/rg01-validated.db --report ${capture_dir}/rg01-validated-report.json --record-evidence ${rg01_evidence} --expected-run-id $(jq -r '.runId' "${rg01_evidence}")"

jq -e '
  .schemaVersion == 5
  and .status == "COMPLETED"
  and .evidenceIntegrity == "VERIFIED"
  and .validation.verdict == "RECOVERY_NOT_OBSERVED"
  and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
  and ([.validation.checkEvaluations[] |
       select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED"
              and .outcome == "PASS")] | length) == 1
  and .recordsRead == false
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
  and .kafkaStateChanged == false
' "$capture_dir/rg01-validated-report.json" || {
    echo "RG-01 validated capture jq check failed. Report content:" >&2
    cat "$capture_dir/rg01-validated-report.json" >&2
    exit 1
}

echo "RG-01 Product check passed: follower outage observed, ISR restored, and independent record evidence validated."

# RG-08 observes cluster-wide metadata. Earlier scenario topics can have leaders on
# the follower selected for this run. Remove those topics before the first sparse
# capture so unrelated leader changes cannot contaminate the observation window.
delete_lab_topic() {
  local topic="$1" topics
  (
    cd "$lab_dir"
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 --delete --topic "$topic"
  )
  for attempt in {1..40}; do
    if ! topics="$(
      cd "$lab_dir"
      MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka-1:19092 --list
    )"; then
      echo "Cannot check topic deletion: $topic" >&2
      return 1
    fi
    if ! grep -Fxq "$topic" <<< "$topics"; then
      return 0
    fi
    sleep 0.5
  done
  echo "Topic deletion did not complete: $topic" >&2
  return 1
}

echo "Isolating RG-08 from topics created by earlier scenarios."
delete_lab_topic "recoveryguard-observer-check"
if [[ -n "$failure_topic" ]]; then delete_lab_topic "$failure_topic"; fi
for topic in "${rg06_topics[@]}"; do delete_lab_topic "$topic"; done
if [[ -n "$rg01_topic" ]]; then delete_lab_topic "$rg01_topic"; fi

# RG-08: create a short follower outage entirely between two Product snapshots.
for attempt in 1 2 3 4 5; do
  rg08_run="observer-integration-rg08-${GITHUB_RUN_ID:-local}-${BASHPID}-${RANDOM}-${attempt}"
  rg08_topic="recoveryguard-observer-${rg08_run}"
  rg08_topics+=("$rg08_topic")
  rg08_output="$capture_dir/rg08/$attempt"
  mkdir -p "$rg08_output"
  rg08_db="$capture_dir/rg08-$attempt.db"
  rg08_report="$capture_dir/rg08-$attempt-report.json"
  rg08_capture_log="$capture_dir/rg08-$attempt-capture.log"

  (
    cd "$lab_dir"
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:19092 \
      --create --topic "$rg08_topic" --partitions 1 --replication-factor 3 \
      --config min.insync.replicas=2 \
      --config cleanup.policy=delete \
      --config retention.ms=3600000
    java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
      --output-dir "$(java_path "$rg08_output")" \
      --run-id "$rg08_run" --topic "$rg08_topic" \
      --bootstrap-servers localhost:29092 \
      --description "RG-08 short follower outage inside Product observation gap, repetition $attempt"
  )

  mvn --batch-mode --no-transfer-progress -q \
    -DskipTests exec:java \
    -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
    "-Dexec.args=--bootstrap-server ${failure_bootstrap_servers} --observations 3 --interval-ms 60000 --timeout-ms 30000 --database ${rg08_db} --report ${rg08_report}" \
    > "$rg08_capture_log" 2>&1 &
  rg08_capture_pid=$!

  rg08_lab_status=0
  (
    cd "$lab_dir"
    RG08_CAPTURE_DB="$rg08_db" \
    RG08_RECORD_COUNT=15000 \
    RG08_INTERVAL_MS=5 \
    RG08_OBSERVATION_INTERVAL_MS=60000 \
    RG08_MONITOR_INTERVAL_MS=100 \
    RG08_OUTAGE_HOLD_MS=750 \
      bash scripts/rg-08-observation-gap.sh "$rg08_run" "$rg08_topic" "$rg08_output"
  ) || rg08_lab_status=$?

  rg08_capture_status=0
  wait "$rg08_capture_pid" || rg08_capture_status=$?
  rg08_capture_pid=""
  if [[ "$rg08_lab_status" -ne 0 || "$rg08_capture_status" -ne 0 ]]; then
    echo "RG-08 repetition $attempt Lab status=$rg08_lab_status Product status=$rg08_capture_status" >&2
    cat "$rg08_capture_log" >&2
    exit 1
  fi

  rg08_lab_report="$rg08_output/reports/$rg08_run-verification.json"
  rg08_bundle="$rg08_output/reports/$rg08_run-evidence.json"
  rg08_scenario="$rg08_output/$rg08_run/scenario.json"
  test -s "$rg08_db" && test -s "$rg08_report" && test -s "$rg08_lab_report" \
    && test -s "$rg08_bundle" && test -s "$rg08_scenario"

  jq -e '
    .scenarioId == "RG-08"
    and .sparseBeforeEqualsAfter == true
    and .highFrequencySawIsrTwo == true
    and .highFrequencySawIsrThree == true
    and .confirmedWrites == 15000
    and .labVerifier.status == "PASS"
    and .labVerifier.missingConfirmedWrites == 0
  ' "$rg08_scenario" >/dev/null

  jq -e '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .observationCount == 3
    and .evidenceIntegrity == "VERIFIED"
    and .validation.verdict == "RECOVERY_NOT_OBSERVED"
    and .validation.dataIntegrityVerdict == "NOT_ASSESSED"
    and ([.validation.checkEvaluations[] |
         select(.checkId == "RECOVERY_TRANSITION_OBSERVED"
                and .outcome == "NOT_OBSERVED")] | length) == 1
    and ([.timeline[] | select(.type != "SNAPSHOT")] | length) == 0
    and (.detectedSignalCounts.BROKER_UNAVAILABLE // 0) == 0
    and (.detectedSignalCounts.BROKER_AVAILABLE // 0) == 0
    and (.detectedSignalCounts.ISR_CHANGED // 0) == 0
    and (.detectedSignalCounts.LEADER_CHANGED // 0) == 0
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$rg08_report" || {
    echo "RG-08 Product check $attempt/5 jq check failed. Report content:" >&2
    cat "$rg08_report" >&2
    exit 1
  }

  echo "RG-08 Product check $attempt/5 passed: Lab saw ISR 3->2->3; Product saw no transition between sparse snapshots."
  delete_lab_topic "$rg08_topic"
done
echo "All five RG-08 Lab/Product comparisons passed."
