#!/bin/bash

set -m
set -euo pipefail

CB_USERNAME="${CB_USERNAME:-user}"
CB_PASSWORD="${CB_PASSWORD:-123456}"

rm -f /tmp/cb-ready

/entrypoint.sh couchbase-server &

check_db() {
  curl --silent --fail --max-time 5 http://127.0.0.1:8091/pools > /dev/null
}

i=1
log() {
  echo "[$i] [$(date +"%T")] $*"
  i=$((i + 1))
}

max_wait=120
attempt=0
until check_db; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge "$max_wait" ]; then
    >&2 log "Timed out waiting for Couchbase Server after ${max_wait}s"
    exit 1
  fi
  >&2 log "Waiting for Couchbase Server to be available ..."
  sleep 1
done

init_ok=0
for init_try in $(seq 1 15); do
  if couchbase-cli cluster-init -c 127.0.0.1 \
    --cluster-name Cluster \
    --cluster-username "$CB_USERNAME" \
    --cluster-password "$CB_PASSWORD" \
    --services data \
    --cluster-ramsize 1024; then
    init_ok=1
    break
  fi
  >&2 log "cluster-init attempt ${init_try} failed; retrying ..."
  sleep 2
done
if [ "$init_ok" -ne 1 ]; then
  >&2 log "cluster-init failed after retries"
  exit 1
fi

couchbase-cli bucket-create -c 127.0.0.1 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket dcp-test --bucket-type couchbase --bucket-ramsize 512 \
  --bucket-replica 0 --enable-flush 1 --wait

couchbase-cli bucket-create -c 127.0.0.1 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket live-test --bucket-type couchbase --bucket-ramsize 256 \
  --bucket-replica 0 --enable-flush 1 --wait

couchbase-cli bucket-create -c 127.0.0.1 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket checkpoint --bucket-type couchbase --bucket-ramsize 128 \
  --bucket-replica 0 --enable-flush 1 --wait

couchbase-cli collection-manage -c 127.0.0.1 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket live-test --create-scope shop

couchbase-cli collection-manage -c 127.0.0.1 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket live-test --create-collection shop.orders

cbimport json -c couchbase://127.0.0.1 -u "$CB_USERNAME" -p "$CB_PASSWORD" \
  -b dcp-test -d file:///opt/couchbase/samples/travel-sample.zip -f sample \
  --threads 4

# Wait for KV persistence queue on dcp-test to drain.
drained=0
for _ in $(seq 1 60); do
  stats="$(curl -sf --max-time 5 -u "${CB_USERNAME}:${CB_PASSWORD}" http://127.0.0.1:8091/pools/default/buckets/dcp-test/stats || true)"
  if [ -z "$stats" ]; then
    sleep 1
    continue
  fi
  q="$(printf '%s' "$stats" | grep -o '"ep_queue_size":\[[^]]*\]' | grep -o '[0-9]*' | tail -n 1 || true)"
  if [ "$q" = "0" ]; then
    drained=1
    break
  fi
  sleep 1
done
if [ "$drained" -ne 1 ]; then
  >&2 log "WARNING: dcp-test ep_queue_size did not reach 0 within 60s"
fi

touch /tmp/cb-ready
log "couchbase-dev ready"

fg 1
