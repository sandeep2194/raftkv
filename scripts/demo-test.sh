#!/usr/bin/env bash
# End-to-end check of the compose demo: three containers, a write, a follower read through the redirect,
# the leader killed, a write on the survivors, the old leader back and caught up.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=raftkv-demo
trap 'docker compose logs --tail 30 || true; docker compose down -v --remove-orphans || true' EXIT

kv() { docker compose exec -T node1 raftkv "$@"; }
kv2() { docker compose exec -T node2 raftkv "$@"; }

docker compose up -d --build
for i in $(seq 1 60); do
  if kv put -addr node1:8081 greeting hello 2>/dev/null; then break; fi
  sleep 1
done
echo "write ok"
test "$(kv get -addr node2:8082 greeting)" = hello
echo "read through a follower ok"

leader=$(for n in 1 2 3; do
  if docker compose exec -T node$n raftkv status -addr node$n:808$n | grep -q '"role": "leader"'; then echo $n; fi
done)
echo "leader is node$leader"
docker compose stop node$leader
survivor=$(( leader % 3 + 1 ))
other=$(( survivor % 3 + 1 ))
addrs="node$survivor:808$survivor,node$other:808$other"
for i in $(seq 1 60); do
  if docker compose exec -T node$survivor raftkv put -addr "$addrs" after failover 2>/dev/null; then break; fi
  sleep 1
done
test "$(docker compose exec -T node$survivor raftkv get -addr "$addrs" after)" = failover
echo "failover ok"
docker compose start node$leader
for i in $(seq 1 60); do
  commit=$(docker compose exec -T node$leader raftkv status -addr node$leader:808$leader | grep -m1 '"applied"' | tr -dc 0-9 || true)
  if [ -n "$commit" ] && [ "$commit" -ge 4 ]; then break; fi
  sleep 1
done
echo "restarted node caught up (applied=$commit)"
test "$(docker compose exec -T node$leader raftkv get -addr node$leader:808$leader after)" = failover
echo "DEMO OK"
