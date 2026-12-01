#!/usr/bin/env bash
set -euo pipefail
export TZ=UTC
project="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
base="file://$work"
echo "Example data and results: $work"
submit="${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit"
options=(--master 'local[2]' --driver-memory 512m --conf spark.sql.shuffle.partitions=2
         --conf spark.ui.enabled=false --py-files "$project/src/scripts/lake.py")
args=(--base "$base" --area sandbox --as-of 2022-02-02)
mkdir -p "$work/reference"
cp "$project/data/geo.csv" "$work/reference/geo.csv"
"$submit" "${options[@]}" "$project/tests/example.py" create "$base"
"$submit" "${options[@]}" "$project/src/scripts/prepare_events.py" "${args[@]}" --events "$base/input"
"$submit" "${options[@]}" "$project/src/scripts/users.py" "${args[@]}"
"$submit" "${options[@]}" "$project/src/scripts/zones.py" "${args[@]}"
"$submit" "${options[@]}" "$project/src/scripts/friends.py" "${args[@]}" --processed-at 2022-02-03T00:00:00Z
"$submit" "${options[@]}" "$project/tests/example.py" check "$base"
