#!/bin/bash
set -euo pipefail

if [[ "$1" == namenode && ! -f /hdfs/name/current/VERSION ]]; then
    hdfs namenode -format -nonInteractive
fi

exec hdfs "$1"
