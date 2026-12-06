#!/bin/bash
set -m
set -euo pipefail

rm -f /tmp/cb-ready

# Start Couchbase Server in background.
/entrypoint.sh couchbase-server &

# Wait for Couchbase REST endpoint to become available.
until curl -sf http://127.0.0.1:8091/pools > /dev/null; do
  sleep 1
done

# Initialize single-node KV-only cluster (lean RAM footprint for local demo).
couchbase-cli cluster-init -c 127.0.0.1:8091 \
  --cluster-username user \
  --cluster-password password \
  --services data \
  --cluster-ramsize 512

# Create source bucket and dedicated checkpoint metadata bucket.
couchbase-cli bucket-create -c 127.0.0.1:8091 \
  --username user \
  --password password \
  --bucket dcp-test \
  --bucket-type couchbase \
  --bucket-ramsize 256 \
  --bucket-replica 0 \
  --wait

couchbase-cli bucket-create -c 127.0.0.1:8091 \
  --username user \
  --password password \
  --bucket checkpoint \
  --bucket-type couchbase \
  --bucket-ramsize 128 \
  --bucket-replica 0 \
  --wait

touch /tmp/cb-ready
fg 1
