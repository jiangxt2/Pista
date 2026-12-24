#!/usr/bin/env bash

set -euo pipefail

clickhouse_packages="com.pista.spark.sql.clickhouse.meta,com.pista.spark.sql.connector.clickhouse"
doris_packages="com.pista.spark.sql.doris.meta,com.pista.spark.sql.connector.doris"
iceberg_packages="com.pista.spark.sql.batch.iceberg"
support_packages="com.pista.spark.sql.test.util,com.pista.spark.sql.batch,com.pista.spark.sql.test.container"

run_requested_shard() {
  local name="$1"
  local packages=""
  local profile="it"
  local submitter_tags=""
  local inventory_dir="${PISTA_JVM_REPORT:-}"
  case "$name" in
    clickhouse)
      packages="$clickhouse_packages"
      ;;
    doris)
      packages="$doris_packages"
      ;;
    iceberg)
      packages="$iceberg_packages"
      profile=""
      ;;
    jvm)
      profile=""
      ;;
    support)
      packages="$support_packages"
      ;;
    submitter|submitter-standard|submitter-spark|submitter-clickhouse|submitter-doris)
      profile="submitter-it"
      case "$name" in
        submitter-standard)
          submitter_tags="com.pista.SparkSubmitterIT,com.pista.ClickHouseSubmitterIT"
          ;;
        submitter-spark) submitter_tags="com.pista.SparkSubmitterIT" ;;
        submitter-clickhouse) submitter_tags="com.pista.ClickHouseSubmitterIT" ;;
        submitter-doris) submitter_tags="com.pista.DorisSubmitterIT" ;;
      esac
      ;;
    *)
      echo "Unknown Domain IT shard: $name" >&2
      return 1
      ;;
  esac

  local report_dir
  report_dir="pista-it-${name}-$(date +%s)-$$"
  if [[ -n "$inventory_dir" && ! "$inventory_dir" =~ ^pista-it-jvm-[a-zA-Z0-9_-]+$ ]]; then
    echo "Invalid JVM report directory: $inventory_dir" >&2
    return 1
  fi
  if [[ "$name" == jvm ]]; then
    report_dir="${inventory_dir:-$report_dir}"
    inventory_dir=""
  fi
  local log_file="target/${report_dir}/run.log"
  mkdir -p "target/${report_dir}"
  local report_option="-Dpista.test.report.directory=${report_dir}"
  local discovery_args=(
    "-Dpista.it.clickhouse.packages=$clickhouse_packages"
    "-Dpista.it.doris.packages=$doris_packages"
    "-Dpista.it.iceberg.packages=$iceberg_packages"
    "-Dpista.it.support.packages=$support_packages"
  )
  local args=(-B test "$report_option")
  local report_args=("$name" "$report_dir")
  if [[ "$name" == jvm ]]; then
    report_args=(iceberg "$report_dir" --jvm)
  fi
  if [[ -n "$inventory_dir" ]]; then
    report_args+=(--inventory-directory "$inventory_dir")
    python3 -B scripts/verify_it_reports.py "${report_args[@]}" --before | tee "$log_file"
  else
    args+=("${discovery_args[@]}")
    profile="ci-discovery${profile:+,$profile}"
  fi
  if [[ -n "$profile" ]]; then
    args+=("-P${profile}")
  fi
  if [[ -n "$packages" ]]; then
    args+=("-DmembersOnlySuites=${packages}")
  fi
  if [[ -n "$submitter_tags" ]]; then
    args+=("-Dpista.it.submitter.tags=$submitter_tags")
  fi
  ./mvnw "${args[@]}" 2>&1 | tee -a "$log_file"
  python3 -B scripts/verify_it_reports.py "${report_args[@]}" | tee -a "$log_file"
}

if (( $# == 0 )); then
  set -- clickhouse doris support
fi
for shard in "$@"; do
  run_requested_shard "$shard"
done
