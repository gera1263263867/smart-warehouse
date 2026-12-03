#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
dc() { docker compose "$@"; }

wait_for_nodes() {
  local expected="$1"
  local state
  for ((attempt=0; attempt<90; attempt++)); do
    state=$(dc exec -T cassandra-1 nodetool status 2>/dev/null || true)
    local count
    count=$(awk -v state="$expected" '$1 == state { count++ } END { print count+0 }' <<<"$state")
    if [[ "$expected:$count" == "UN:3" || "$expected:$count" == "DN:1" ]]; then
      printf '%s\n' "$state"
      return 0
    fi
    sleep 2
  done
  printf '%s\n' "$state" >&2
  return 1
}

check_health() {
  for ((attempt=0; attempt<90; attempt++)); do
    if curl --silent --fail "http://localhost:${CONSUMER_PORT:-8000}/health"; then
      return 0
    fi
    sleep 2
  done
  return 1
}

restore_node=0
restore_consumer=0
restore_services() {
  if ((restore_node)); then docker start cassandra-2 >/dev/null || true; fi
  if ((restore_consumer)); then dc start consumer || true; fi
}
trap restore_services EXIT

dc up -d --build
check_health
wait_for_nodes UN
dc run --rm checks base

sku="fault-$(date +%s)-$$"
dc run --rm -e "DEMO_SKU=$sku" checks cluster-before
restore_node=1
docker stop cassandra-2
wait_for_nodes DN
dc run --rm -e "DEMO_SKU=$sku" checks cluster-down
docker start cassandra-2
restore_node=0
wait_for_nodes UN

dc run --rm checks metrics
restore_consumer=1
dc stop consumer
dc run --rm checks backlog
dc start consumer
restore_consumer=0
check_health
dc run --rm checks drain
echo "PASS all eight assignment scenarios"
