#!/usr/bin/env bash
set -Eeuo pipefail

# Run from the Product repository root. The pinned Lab checkout is supplied by CI.
LAB_DIR="${LAB_DIR:-.ci/recoveryguard-lab}"
PRODUCT_JAR="${PRODUCT_JAR:-target/recoveryguard-0.1.0-SNAPSHOT.jar}"
OUTPUT_ROOT="${RG02_PRODUCT_OUTPUT:-/tmp/recoveryguard-p13-rg02}"
BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:29101,localhost:29102,localhost:29103,localhost:29104,localhost:29105,localhost:29106}"
REPETITIONS="${RG02_PRODUCT_REPETITIONS:-3}"
RECORD_COUNT="${RG02_RECORD_COUNT:-32000}"

[[ -d "$LAB_DIR" ]] || { echo "Pinned Lab checkout is missing: $LAB_DIR" >&2; exit 2; }
[[ -s "$PRODUCT_JAR" ]] || { echo "Product JAR is missing: $PRODUCT_JAR" >&2; exit 2; }
[[ "$REPETITIONS" =~ ^[1-9][0-9]*$ ]] || exit 2
mkdir -p "$OUTPUT_ROOT" "$LAB_DIR/runs/rg02-p13"

for attempt in $(seq 1 "$REPETITIONS"); do
  run_id="p13-rg02-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}-$attempt"
  topic="p13-recoveryguard-rg02-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}-$attempt"
  lab_output="runs/rg02-p13"
  run_output="$LAB_DIR/$lab_output/$run_id"
  lab_report="$LAB_DIR/$lab_output/reports/$run_id-verification.json"
  evidence_bundle="$LAB_DIR/$lab_output/reports/$run_id-evidence.json"
  product_report="$OUTPUT_ROOT/$run_id-product-report.json"
  product_db="$OUTPUT_ROOT/$run_id-product.db"

  echo "=== P13 RG-02 Product integration $attempt/$REPETITIONS ==="
  (
    cd "$LAB_DIR"
    RG02_OUTPUT="$lab_output" \
    RG02_RECORD_COUNT="$RECORD_COUNT" \
    RG02_COMPOSE_PROJECT="${RG02_COMPOSE_PROJECT:-recoveryguard-p13-rg02}" \
      bash scripts/rg-02-reassignment-second-failure.sh "$run_id" "$topic" "$lab_output"
  )

  test -s "$run_output/manifest.json"
  test -s "$lab_report"
  test -s "$evidence_bundle"
  jq -e --arg run "$run_id" --arg topic "$topic" '
    .runId == $run and .topic == $topic
  ' "$run_output/manifest.json" >/dev/null
  jq -e --arg run "$run_id" '
    .status == "PASS"
    and .scanComplete == true
    and .confirmedWrites == 32000
    and .preservedWrites == 32000
    and .missingConfirmedWrites == 0
    and .payloadMismatches == 0
    and .locationMismatches == 0
  ' "$lab_report" >/dev/null
  jq -e --arg run "$run_id" '
    .schemaVersion == 1
    and .runId == $run
    and .producerAcknowledgements.complete == true
    and .postRecoveryReadback.complete == true
    and .producerAcknowledgements.sourceId != .postRecoveryReadback.sourceId
    and ([.producerAcknowledgements.outcomes[] | select(.outcome == "ACKNOWLEDGED")] | length) == 32000
    and ([.postRecoveryReadback.records[]] | length) == 32000
  ' "$evidence_bundle" >/dev/null

  set +e
  java -jar "$PRODUCT_JAR" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --observations 3 --interval-ms 100 \
    --database "$product_db" --report "$product_report" \
    --record-evidence "$evidence_bundle" --expected-run-id "$run_id"
  cli_status=$?
  set -e

  # Exit 20 is valid only when the report proves completed, verified record
  # integrity but leaves recovery inconclusive. Never ignore other exit codes.
  case "$cli_status" in
    0|20) ;;
    *)
      echo "Product CLI failed with unexpected exit code $cli_status" >&2
      exit "$cli_status"
      ;;
  esac

  jq -e --argjson cli_status "$cli_status" '
    .schemaVersion == 5
    and .status == "COMPLETED"
    and .evidenceIntegrity == "VERIFIED"
    and .validation.dataIntegrityVerdict == "DATA_INTEGRITY_VALIDATED"
    and .integrityVerdict == "DATA_INTEGRITY_VALIDATED"
    and (
      ($cli_status == 20 and .recoveryVerdict == "INCONCLUSIVE")
      or
      ($cli_status == 0 and .recoveryVerdict == "RECOVERY_VALIDATED")
    )
    and ([.validation.checkEvaluations[] |
      select(.checkId == "RECORD_ACKNOWLEDGEMENTS_PRESERVED" and .outcome == "PASS")] | length) == 1
    and .recordsRead == false
    and .consumerGroupJoined == false
    and .offsetsCommitted == false
    and .kafkaStateChanged == false
  ' "$product_report" >/dev/null

  cp "$lab_report" "$OUTPUT_ROOT/$run_id-lab-verification.json"
  cp "$evidence_bundle" "$OUTPUT_ROOT/$run_id-lab-evidence.json"
  cp "$run_output/manifest.json" "$OUTPUT_ROOT/$run_id-manifest.json"
  echo "P13 RG-02 Product integration $attempt/$REPETITIONS PASS"
done

echo "All P13 RG-02 Lab/Product comparisons passed."
