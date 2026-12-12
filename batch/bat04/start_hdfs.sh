#!/bin/bash
set -e

hdfs namenode -format -nonInteractive

hdfs namenode &
NN=$!

hdfs datanode &
DN=$!

trap "kill $NN $DN 2>/dev/null || true" TERM INT EXIT

while kill -0 "$NN" 2>/dev/null &&
      kill -0 "$DN" 2>/dev/null
do
    sleep 2
done

exit 1
