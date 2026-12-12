#!/bin/bash
set -euo pipefail
export LC_ALL=C

mode=${1:-with-combiner}
output="/results/$mode-$(date +%s)-$$"
job_args=(
    -D mapreduce.job.reduces=1
    -files /lab/mapper.awk,/lab/sum.awk
    -input /events/events.csv -output "$output"
    -mapper 'awk -f mapper.awk' -reducer 'awk -f sum.awk'
)

case "$mode" in
    with-combiner|outage) job_args+=(-combiner 'awk -f sum.awk') ;;
    without-combiner) ;;
    *) echo 'Usage: run-job.sh [with-combiner|without-combiner|outage]' >&2; exit 2 ;;
esac

hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar "${job_args[@]}"

printf '\n%-16s %12s %16s\n' TYPE COUNT AMOUNT
hdfs dfs -cat "$output/part-*" | awk -F '\t' '{printf "%-16s %12s %16.2f\n", $1, $2, $3 / 100}'
