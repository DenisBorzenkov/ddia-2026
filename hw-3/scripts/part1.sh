#!/usr/bin/env bash
# Часть 1: fsck файла, задача без combiner и с ним, сравнение счётчиков, проверка по манифесту.
set -euo pipefail
cd "$(dirname "$0")/.."

R=results/part1
mkdir -p "$R"
SUMMARY=results/summary.md
FILE=/data/events/events.csv

c() { docker compose exec -T client "$@"; }

c hdfs dfs -ls -h /data/events | tee "$R/0-ls.txt"
c report.py fsck "$FILE" | tee "$R/1-fsck.txt"

for mode in no-combiner combiner; do
  c run-job.sh "$mode" | tee "$R/2-job-$mode.log"
  c report.py check "/out/events-by-type-$mode" "/tmp/job-$mode.log" | tee "$R/2-check-$mode.txt"
done
c report.py compare /tmp/job-no-combiner.log /tmp/job-combiner.log | tee "$R/2-combiner.txt"

blocks=$(sed -n 's/.*Total blocks (validated):[[:space:]]*\([0-9]*\).*/\1/p' "$R/1-fsck.txt" | head -1)
{
  echo "### Часть 1: Hadoop"
  echo
  echo "* файл: $(awk '/events.csv$/ {print $5, $6}' "$R/0-ls.txt"), блоков: ${blocks:-н/д}"
  echo
  echo '```text'
  cat "$R/2-combiner.txt"
  echo '```'
  echo
} >>"$SUMMARY"
