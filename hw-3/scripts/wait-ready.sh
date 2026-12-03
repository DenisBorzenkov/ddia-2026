#!/usr/bin/env bash
# Ждать готовности стека: init-сервисы завершились с кодом 0, остальные running и healthy.
set -euo pipefail
cd "$(dirname "$0")/.."

TIMEOUT=${TIMEOUT:-900}
n=$(docker compose config --services | wc -l)
ready() {
  docker compose ps -a --format json | jq -se --argjson n "$n" '
    flatten | length == $n and all(.[];
      if (.Service | endswith("-init")) then .State == "exited" and .ExitCode == 0
      else .State == "running" and (.Health == "" or .Health == "healthy") end)' >/dev/null
}
failed() {
  docker compose ps -a --format json | jq -se '
    flatten | any(.[]; (.Service | endswith("-init")) and .State == "exited" and .ExitCode != 0)' >/dev/null
}
start=$SECONDS
until ready; do
  if failed || [ $((SECONDS - start)) -ge "$TIMEOUT" ]; then
    docker compose ps -a
    exit 1
  fi
  sleep 5
done
echo "стек готов за $((SECONDS - start)) с"
docker compose ps -a --format 'table {{.Service}}\t{{.State}}\t{{.Status}}'
