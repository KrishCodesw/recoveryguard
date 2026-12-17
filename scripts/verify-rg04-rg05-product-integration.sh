#!/usr/bin/env bash
set -Eeuo pipefail

LAB_DIR="${LAB_DIR:-.ci/recoveryguard-lab}"
PRODUCT_JAR="${PRODUCT_JAR:-target/recoveryguard-0.1.0-SNAPSHOT.jar}"
OUTPUT_ROOT="${P13_LIVE_OUTPUT:-/tmp/recoveryguard-p13-live}"
PROJECT="${P13_LIVE_COMPOSE_PROJECT:-recoveryguard-p13-live}"
BOOTSTRAP="${P13_LIVE_BOOTSTRAP_SERVERS:-localhost:29101,localhost:29102,localhost:29103,localhost:29104,localhost:29105,localhost:29106}"
LAB_OUTPUT="runs/p13-live"
mkdir -p "$OUTPUT_ROOT" "$LAB_DIR/$LAB_OUTPUT/reports"

cleanup() {
  local status=$?
  trap - EXIT
  docker compose --project-name "$PROJECT" -f "$LAB_DIR/docker-compose.rg02.yml" down --volumes --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

[[ -d "$LAB_DIR" && -s "$PRODUCT_JAR" ]] || {
  echo "Product JAR or pinned Lab checkout is missing." >&2
  exit 2
}
test "$(git -C "$LAB_DIR" rev-parse HEAD)" = "$LAB_SHA"
mvn --batch-mode --no-transfer-progress -f "$LAB_DIR/ground-truth/pom.xml" clean verify
docker compose --project-name "$PROJECT" -f "$LAB_DIR/docker-compose.rg02.yml" up -d --wait --wait-timeout 300

assert_signal_overlaps_lab_fault() {
  local run_id="$1" signal="$2"
  local ledger="$LAB_DIR/$LAB_OUTPUT/$run_id/events.jsonl"
  local signal_times="$OUTPUT_ROOT/$run_id-$signal-times.txt"
  local failure_id started_at ended_at start_ms end_ms observed_at observed_ms

  jq -r --arg signal "$signal" '
    .timeline[] | select(.signal == $signal) | .observedAt
  ' "$final_report" > "$signal_times"
  [[ -s "$signal_times" ]] || {
    echo "$scenario did not record Product signal $signal." >&2
    return 1
  }

  while IFS=
  local scenario="$1" run_id="$2" topic="$3" lab_script="$4"
  shift 4
  local capture_report="$OUTPUT_ROOT/$run_id-capture.json"
  local final_report="$OUTPUT_ROOT/$run_id-product.json"
  local database="$OUTPUT_ROOT/$run_id-product.db"
  local bundle="$LAB_DIR/$LAB_OUTPUT/reports/$run_id-evidence.json"
  local lab_report="$LAB_DIR/$LAB_OUTPUT/reports/$run_id-verification.json"
  local observer_log="$OUTPUT_ROOT/$run_id-observer.log"
  local lab_log="$OUTPUT_ROOT/$run_id-lab.log"
  local observer_pid lab_pid observer_status lab_status capture_id investigation_id evaluation_status

  echo "Starting Product capture for $scenario before the Lab fault."
  java -jar "$PRODUCT_JAR" --bootstrap-server "$BOOTSTRAP" \
    --observations 200 --interval-ms 1000 --timeout-ms 5000 --deadline-ms 3600000 \
    --database "$database" --report "$capture_report" \
    >"$observer_log" 2>&1 &
  observer_pid=$!

  (
    cd "$LAB_DIR"
    "$@" bash "$lab_script" "$run_id" "$topic" "$LAB_OUTPUT"
  ) >"$lab_log" 2>&1 &
  lab_pid=$!

  set +e
  wait "$lab_pid"
  lab_status=$?
  wait "$observer_pid"
  observer_status=$?
  set -e

  if [[ "$lab_status" -ne 0 ]]; then
    cat "$lab_log" >&2
    echo "$scenario Lab runner failed: $lab_status" >&2
    return "$lab_status"
  fi
  if [[ "$observer_status" -ne 0 && "$observer_status" -ne 10 && "$observer_status" -ne 20 ]]; then
    cat "$observer_log" >&2
    echo "$scenario Product capture failed: $observer_status" >&2
    return "$observer_status"
  fi

  test -s "$capture_report"
  test -s "$database"
  test -s "$lab_report"
  test -s "$bundle"

  jq -e '
    (.status == "PASS" or .status == "INCONCLUSIVE")
    and .scanComplete == true
    and .confirmedWrites > 0 and .preservedWrites == .confirmedWrites
    and .missingConfirmedWrites == 0
    and .payloadMismatches == 0 and .locationMismatches == 0
    and .duplicateRecordIds == 0 and .contradictoryProducerOutcomes == 0
  ' "$lab_report" >/dev/null

  jq -e --arg run "$run_id" '
    .schemaVersion == 1 and .runId == $run
    and .producerAcknowledgements.complete == true
    and .postRecoveryReadback.complete == true
    and .producerAcknowledgements.sourceId != .postRecoveryReadback.sourceId
  ' "$bundle" >/dev/null

  capture_id="$(jq -er '.captureId' "$capture_report")"
  investigation_id="$(jq -er '.investigationId' "$capture_report")"
  java -jar "$PRODUCT_JAR" --database "$database" \
    --evaluate-investigation "$investigation_id" --capture-id "$capture_id" \
    --record-evidence "$bundle" --expected-run-id "$run_id" \
    --report "$final_report" >"$OUTPUT_ROOT/$run_id-evaluation.log" 2>&1 || {
      evaluation_status=$?
      if [[ "$evaluation_status" -ne 20 ]]; then
        cat "$OUTPUT_ROOT/$run_id-evaluation.log" >&2
        return "$evaluation_status"
      fi
    }

  expected_integrity="$(jq -r '
    if any(.producerAcknowledgements.outcomes[]; .outcome == "UNKNOWN")
      or any(.producerAcknowledgements.outcomes[] as $outcome;
          $outcome.outcome == "NOT_ACKNOWLEDGED"
          and any(.postRecoveryReadback.records[]; .recordId == $outcome.recordId))
      or any(.postRecoveryReadback.records[] as $record;
          all(.producerAcknowledgements.outcomes[]; .recordId != $record.recordId))
    then "INCONCLUSIVE" else "DATA_INTEGRITY_VALIDATED" end
  ' "$bundle")"

  jq -e --arg expected "$expected_integrity" '
    .schemaVersion == 5 and .status == "COMPLETED"
    and .evidenceIntegrity == "VERIFIED"
    and (.observerHealth == "HEALTHY" or .observerHealth == "DEGRADED")
    and .observationCount >= 2
    and .pollAttemptCount == 200
    and .validation.dataIntegrityVerdict == $expected
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$final_report" >/dev/null

  case "$scenario" in
    RG-04)
      assert_signal_overlaps_lab_fault "$run_id" "QUORUM_REPLICA_LAG_CHANGED"
      ;;
    RG-05)
      assert_signal_overlaps_lab_fault "$run_id" "LEADER_CHANGED"
      assert_signal_overlaps_lab_fault "$run_id" "ISR_CHANGED"
      ;;
  esac

  cp "$lab_report" "$OUTPUT_ROOT/$run_id-lab-verification.json"
  cp "$bundle" "$OUTPUT_ROOT/$run_id-lab-evidence.json"
  echo "$scenario Product/Lab integration passed."
}

rg04_run="p13-rg04-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
rg04_topic="p13-recoveryguard-rg04-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
run_live_pair "RG-04" "$rg04_run" "$rg04_topic" "scripts/rg-04-controller-quorum-loss.sh" \
  env RG04_COMPOSE_PROJECT="$PROJECT" RG04_KEEP_TOPOLOGY=1 \
  RG04_RECORD_COUNT=5000 RG04_QUORUM_OUTAGE_SECONDS=12

rg05_run="p13-rg05-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
rg05_topic="p13-recoveryguard-rg05-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
run_live_pair "RG-05" "$rg05_run" "$rg05_topic" "scripts/rg-05-elr-aware-recovery.sh" \
  env RG05_COMPOSE_PROJECT="$PROJECT" RG05_RECORD_COUNT=300

echo "RG-04 and RG-05 Product/Lab integration passed."
\t' read -r failure_id started_at; do
    ended_at="$(jq -r --arg id "$failure_id" '
      select(.eventType == "FAILURE_ENDED" and .failureId == $id) | .endedAt
    ' "$ledger" | tail -n 1)"
    [[ -n "$ended_at" && "$ended_at" != "null" ]] || continue
    start_ms="$(date -u -d "$started_at" +%s%3N)"
    end_ms="$(date -u -d "$ended_at" +%s%3N)"

    while IFS= read -r observed_at; do
      observed_ms="$(date -u -d "$observed_at" +%s%3N)"
      if (( observed_ms >= start_ms && observed_ms <= end_ms )); then
        return 0
      fi
    done < "$signal_times"
  done < <(jq -r '
    select(.eventType == "FAILURE_STARTED") | [.failureId, .startedAt] | @tsv
  ' "$ledger")

  echo "$scenario Product signal $signal was not observed inside a Lab fault window." >&2
  return 1
}

run_live_pair() {
  local scenario="$1" run_id="$2" topic="$3" lab_script="$4"
  shift 4
  local capture_report="$OUTPUT_ROOT/$run_id-capture.json"
  local final_report="$OUTPUT_ROOT/$run_id-product.json"
  local database="$OUTPUT_ROOT/$run_id-product.db"
  local bundle="$LAB_DIR/$LAB_OUTPUT/reports/$run_id-evidence.json"
  local lab_report="$LAB_DIR/$LAB_OUTPUT/reports/$run_id-verification.json"
  local observer_log="$OUTPUT_ROOT/$run_id-observer.log"
  local lab_log="$OUTPUT_ROOT/$run_id-lab.log"
  local observer_pid lab_pid observer_status lab_status capture_id investigation_id evaluation_status

  echo "Starting Product capture for $scenario before the Lab fault."
  java -jar "$PRODUCT_JAR" --bootstrap-server "$BOOTSTRAP" \
    --observations 200 --interval-ms 1000 --timeout-ms 5000 --deadline-ms 3600000 \
    --database "$database" --report "$capture_report" \
    >"$observer_log" 2>&1 &
  observer_pid=$!

  (
    cd "$LAB_DIR"
    "$@" bash "$lab_script" "$run_id" "$topic" "$LAB_OUTPUT"
  ) >"$lab_log" 2>&1 &
  lab_pid=$!

  set +e
  wait "$lab_pid"
  lab_status=$?
  wait "$observer_pid"
  observer_status=$?
  set -e

  if [[ "$lab_status" -ne 0 ]]; then
    cat "$lab_log" >&2
    echo "$scenario Lab runner failed: $lab_status" >&2
    return "$lab_status"
  fi
  if [[ "$observer_status" -ne 0 && "$observer_status" -ne 10 && "$observer_status" -ne 20 ]]; then
    cat "$observer_log" >&2
    echo "$scenario Product capture failed: $observer_status" >&2
    return "$observer_status"
  fi

  test -s "$capture_report"
  test -s "$database"
  test -s "$lab_report"
  test -s "$bundle"

  jq -e '
    (.status == "PASS" or .status == "INCONCLUSIVE")
    and .scanComplete == true
    and .confirmedWrites > 0 and .preservedWrites == .confirmedWrites
    and .missingConfirmedWrites == 0
    and .payloadMismatches == 0 and .locationMismatches == 0
    and .duplicateRecordIds == 0 and .contradictoryProducerOutcomes == 0
  ' "$lab_report" >/dev/null

  jq -e --arg run "$run_id" '
    .schemaVersion == 1 and .runId == $run
    and .producerAcknowledgements.complete == true
    and .postRecoveryReadback.complete == true
    and .producerAcknowledgements.sourceId != .postRecoveryReadback.sourceId
  ' "$bundle" >/dev/null

  capture_id="$(jq -er '.captureId' "$capture_report")"
  investigation_id="$(jq -er '.investigationId' "$capture_report")"
  java -jar "$PRODUCT_JAR" --database "$database" \
    --evaluate-investigation "$investigation_id" --capture-id "$capture_id" \
    --record-evidence "$bundle" --expected-run-id "$run_id" \
    --report "$final_report" >"$OUTPUT_ROOT/$run_id-evaluation.log" 2>&1 || {
      evaluation_status=$?
      if [[ "$evaluation_status" -ne 20 ]]; then
        cat "$OUTPUT_ROOT/$run_id-evaluation.log" >&2
        return "$evaluation_status"
      fi
    }

  expected_integrity="$(jq -r '
    if any(.producerAcknowledgements.outcomes[]; .outcome == "UNKNOWN")
      or any(.producerAcknowledgements.outcomes[] as $outcome;
          $outcome.outcome == "NOT_ACKNOWLEDGED"
          and any(.postRecoveryReadback.records[]; .recordId == $outcome.recordId))
      or any(.postRecoveryReadback.records[] as $record;
          all(.producerAcknowledgements.outcomes[]; .recordId != $record.recordId))
    then "INCONCLUSIVE" else "DATA_INTEGRITY_VALIDATED" end
  ' "$bundle")"

  jq -e --arg expected "$expected_integrity" '
    .schemaVersion == 5 and .status == "COMPLETED"
    and .evidenceIntegrity == "VERIFIED"
    and (.observerHealth == "HEALTHY" or .observerHealth == "DEGRADED")
    and .observationCount >= 2
    and .pollAttemptCount == 200
    and .validation.dataIntegrityVerdict == $expected
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$final_report" >/dev/null

  case "$scenario" in
    RG-04)
      jq -e '(.timeline | map(.signal) | index("QUORUM_REPLICA_LAG_CHANGED")) != null' "$final_report" >/dev/null
      ;;
    RG-05)
      jq -e '
        (.timeline | map(.signal) | index("LEADER_CHANGED")) != null
        and (.timeline | map(.signal) | index("ISR_CHANGED")) != null
      ' "$final_report" >/dev/null
      ;;
  esac

  cp "$lab_report" "$OUTPUT_ROOT/$run_id-lab-verification.json"
  cp "$bundle" "$OUTPUT_ROOT/$run_id-lab-evidence.json"
  echo "$scenario Product/Lab integration passed."
}

rg04_run="p13-rg04-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
rg04_topic="p13-recoveryguard-rg04-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
run_live_pair "RG-04" "$rg04_run" "$rg04_topic" "scripts/rg-04-controller-quorum-loss.sh" \
  env RG04_COMPOSE_PROJECT="$PROJECT" RG04_KEEP_TOPOLOGY=1 \
  RG04_RECORD_COUNT=5000 RG04_QUORUM_OUTAGE_SECONDS=12

rg05_run="p13-rg05-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
rg05_topic="p13-recoveryguard-rg05-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
run_live_pair "RG-05" "$rg05_run" "$rg05_topic" "scripts/rg-05-elr-aware-recovery.sh" \
  env RG05_COMPOSE_PROJECT="$PROJECT" RG05_RECORD_COUNT=300

echo "RG-04 and RG-05 Product/Lab integration passed."
