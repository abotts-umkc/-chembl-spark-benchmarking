#!/usr/bin/env bash
set -euo pipefail
# N100 official SINGLE-NODE ChEMBL trial: default and docs-broadcast, 5 measured repeats each.
ROOT="$HOME/chembl_project"
RUNNER="$ROOT/scripts/benchmark_joins.py"
EXTRACTOR="$ROOT/scripts/extract_trial_metrics.py"
INPUT=/home/albdmc/chembl_project/data/parquet_benchmark_v1
OUTPUT="$ROOT/results/benchmark_narrow_abigail"
[[ -r "$RUNNER" && -r "$EXTRACTOR" ]] || { echo "Missing Python scripts in $ROOT/scripts" >&2; exit 2; }
[[ -d "$INPUT/activities" && -r "$INPUT/activities" ]] || { echo "Cannot access shared Parquet data: $INPUT" >&2; exit 2; }
[[ "$(sha256sum "$RUNNER" | awk '{print $1}')" == "3a9a7313f1322894033a95a0bfb38f3b51b7664d9879201761190ebc574189ce" ]] || { echo "ERROR: benchmark_joins.py checksum differs from frozen version" >&2; exit 2; }
[[ "$(sha256sum "$EXTRACTOR" | awk '{print $1}')" == "19abc345e4b04ed87d0cbb9eea71ca88f37964edf121327d3ba98c709ba5a92d" ]] || { echo "ERROR: extract_trial_metrics.py checksum differs from frozen version" >&2; exit 2; }
mkdir -p "$OUTPUT"
echo "Starting N100 on ONE node; evidence output root: $OUTPUT"
spark-submit --master 'local[8]' --driver-memory 16g "$RUNNER" \
  --input-root "$INPUT" --output-root "$OUTPUT" \
  --width narrow --size 100 --strategies both --warmups 1 --repeats 5
