#!/usr/bin/env bash
set -euo pipefail

python3 /opt/part1/scripts/wait_cluster.py
timeout 30 hdfs dfs -test -d /
python3 /opt/part1/jobs/generate_events.py --output-dir /data/dataset

hdfs dfs -mkdir -p /part1/input /part1/output /part1/metadata /part1/staging

if hdfs dfs -test -e /part1/input/events.csv; then
  echo 'HDFS input already exists; verifying it against the local manifest.'
else
  hdfs dfs -put -f /data/dataset/events.csv /part1/staging/events.csv.uploading
  hdfs dfs -mv /part1/staging/events.csv.uploading /part1/input/events.csv
fi

# Wait for actual replicas, rather than only the configured target of three.
timeout 300 hdfs dfs -setrep -w 3 /part1/input/events.csv
python3 /opt/part1/jobs/verify_hdfs.py \
  --manifest /data/dataset/manifest.json
hdfs dfs -put -f /data/dataset/manifest.json /part1/metadata/manifest.json
echo 'Steps 1–2 complete: input verified and all blocks have three live replicas.'
