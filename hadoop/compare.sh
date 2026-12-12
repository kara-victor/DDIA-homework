#!/bin/bash
set -euo pipefail

logs=$(mktemp -d)
trap 'rm -rf "$logs"' EXIT

for mode in without-combiner with-combiner; do
    if ! bash /lab/run-job.sh "$mode" > "$logs/$mode.log" 2>&1; then
        cat "$logs/$mode.log" >&2
        exit 1
    fi
    printf '\n=== %s ===\n' "$mode"
    # Hadoop logs counters for each task before printing job totals.
    awk '
        /Map output records=/ { map = $0 }
        /Reduce input records=/ { reduce = $0 }
        /Bad rows=/ { bad = $0 }
        END {
            if (map == "" || reduce == "" || bad == "") {
                print "Missing Hadoop job counters" > "/dev/stderr"
                exit 1
            }
            print map
            print reduce
            print bad
        }
    ' "$logs/$mode.log"
    sed -n '/^TYPE /,$p' "$logs/$mode.log" > "$logs/$mode.tsv"
done

diff -u "$logs/without-combiner.tsv" "$logs/with-combiner.tsv"
printf '\nBoth jobs returned the same totals.\n'
cat "$logs/with-combiner.tsv"
