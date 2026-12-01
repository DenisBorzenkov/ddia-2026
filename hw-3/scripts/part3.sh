#!/usr/bin/env bash
# Часть 3: конфиг Redis и три прогона блокировки под нагрузкой.
# stderr docker compose run (Creating/Started) в файлы результатов не попадает.
set -euo pipefail
cd "$(dirname "$0")/.."

R=results/part3
mkdir -p "$R"
SUMMARY=results/summary.md
WORKERS=${WORKERS:-50}
ITERATIONS=${ITERATIONS:-200}

rc() { docker compose exec -T redis redis-cli "$@"; }
load() { docker compose run --rm -T redis-load "$@"; }

{
  echo "== CONFIG GET"
  rc CONFIG GET appendonly
  rc CONFIG GET appendfsync
  rc CONFIG GET maxmemory
  rc CONFIG GET maxmemory-policy
  echo "== INFO persistence (AOF)"
  rc INFO persistence | grep -E '^(aof_enabled|aof_rewrite_in_progress|aof_last_write_status|aof_last_bgrewrite_status):'
  echo "== AOF на диске"
  docker compose exec -T redis ls -la /data/appendonlydir
} 2>&1 | tee "$R/0-config.txt"

load nolock --workers "$WORKERS" --iterations "$ITERATIONS" | tee "$R/1-nolock.txt"
load lock --workers "$WORKERS" --iterations "$ITERATIONS" | tee "$R/2-lock.txt"
load pause | tee "$R/3-pause.txt"

{
  echo "== INFO commandstats после прогонов"
  rc INFO commandstats | grep -E '^cmdstat_(get|set|hget|hset|incr|del|evalsha|eval):'
} 2>&1 | tee "$R/4-commandstats.txt"

# в названиях полей есть «/», поэтому разделитель sed - «|»
val() { sed -n "s|^$2  *||p" "$1" | head -1; }
{
  echo "### Часть 3: Redis"
  echo
  echo "* без блокировки: $(val "$R/1-nolock.txt" 'итоговое значение') из $(val "$R/1-nolock.txt" 'ожидаемое значение'), потеряно $(val "$R/1-nolock.txt" 'потеряно обновлений')"
  echo "* с блокировкой: $(val "$R/2-lock.txt" 'итоговое значение') из $(val "$R/2-lock.txt" 'ожидаемое значение'), $(val "$R/2-lock.txt" 'критических секций/с') секций/с, ожидание p50/p95/p99/max $(val "$R/2-lock.txt" 'ожидание лока p50 / p95 / p99 / max, мс') мс"
  echo "* пауза владельца: $(val "$R/3-pause.txt" 'хранилище с fencing')"
  echo
} >>"$SUMMARY"
