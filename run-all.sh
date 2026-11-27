#!/usr/bin/env bash
# Run the full logsim experiment suite and leave everything under out/.
set -euo pipefail

cd "$(dirname "$0")"
BIN=./logsim
go build -o "$BIN" ./cmd/logsim

echo "== 1/4 single scenario sanity =="
"$BIN" run --profile chatty --disk throttle --logger sync --out out/sanity >/dev/null

echo "== 2/4 full matrix (profiles x disks x loggers x collector faults) =="
"$BIN" matrix --out out/matrix

echo "== 3/4 SLO threshold sweep, all four write paths =="
for lg in sync locked async-block async-drop; do
  "$BIN" sweep --profile chatty --logger "$lg" --slo-us 50000 --out "out/sweep-$lg"
done

echo "== 4/4 real SIGKILL crash-loss experiment =="
"$BIN" crash --kill-at 4s --out out/crash

cat <<'TIP'

Done. Explore the results:
  ./logsim web --data out/matrix --addr :8080
  open http://localhost:8080
Key artifacts:
  out/matrix/report.json      prediction vs actual + black-box verdicts
  out/crash/report.json       measured vs predicted crash loss
  out/sweep-*/report.json     SLO breach disk-latency per write path
TIP
