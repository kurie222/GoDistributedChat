#!/usr/bin/env bash
set -euo pipefail

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required"
  exit 1
fi

COMPOSE_FILE="${COMPOSE_FILE:-deploy/docker-compose.distributed.yml}"

echo "[1/4] bring up cluster"
docker compose -f "${COMPOSE_FILE}" up -d

echo "[2/4] warm up 10s"
sleep 10

echo "[3/4] kill one chat node"
docker compose -f "${COMPOSE_FILE}" stop chatnode2
sleep 5

echo "[4/4] inspect scheduler load and recover"
curl -fsS "http://127.0.0.1:8080/nodes/load" || true
docker compose -f "${COMPOSE_FILE}" start chatnode2
sleep 5
curl -fsS "http://127.0.0.1:8080/nodes/load" || true

echo "fault drill completed"
