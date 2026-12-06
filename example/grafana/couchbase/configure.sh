#!/bin/bash
set -m
set -euo pipefail

rm -f /tmp/cb-ready

# Start Couchbase Server in background.
/entrypoint.sh couchbase-server &

# Wait for Couchbase REST endpoint to become available.
attempts=0
until curl -sf --max-time 5 http://127.0.0.1:8091/pools > /dev/null; do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 90 ]; then
    echo "Timed out waiting for Couchbase REST endpoint" >&2
    exit 1
  fi
  sleep 1
done

# Initialize single-node KV-only cluster (lean RAM footprint for local demo),
# retrying briefly if ns_server is still finishing bootstrap.
init_attempts=0
until couchbase-cli cluster-init -c 127.0.0.1:8091 \
  --cluster-username user \
  --cluster-password password \
  --services data \
  --cluster-ramsize 512; do
  init_attempts=$((init_attempts + 1))
  if [ "$init_attempts" -ge 15 ]; then
    echo "Failed to initialize Couchbase cluster" >&2
    exit 1
  fi
  sleep 2
done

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
