#!/bin/bash
set -euo pipefail

# Wait for all three DataNodes before uploading.
for attempt in {1..60}; do
    if hdfs dfsadmin -report -live | grep -q '^Live datanodes (3):'; then
        break
    fi
    if [[ "$attempt" == 60 ]]; then
        echo 'Three live DataNodes did not register in time' >&2
        exit 1
    fi
    sleep 3
done

hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /events

if ! hdfs dfs -test -e /events/events.csv; then
    hdfs dfs -rm -f /events/events.tmp /events/events.tmp._COPYING_
    awk -f /lab/generate.awk | hdfs dfs -put - /events/events.tmp
    hdfs dfs -mv /events/events.tmp /events/events.csv
fi

hdfs dfs -ls -h /events/events.csv
