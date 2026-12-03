#!/bin/sh
# 사용: docker compose -f docker-compose.loadtest.yml run --rm --use-aliases jmeter [계획.jmx] [-J옵션...]
#   계획 기본값: coupon-group.jmx
#   결과: monitoring/jmeter/results/<시각>-<계획>/ (result.jtl, jmeter.log, report/index.html)
set -e
PLAN=coupon-group.jmx
case "$1" in *.jmx) PLAN=$1; shift ;; esac
OUT=/results/$(date +%Y%m%d-%H%M%S)-${PLAN%.jmx}
mkdir -p "$OUT"
echo "plan=$PLAN  results=monitoring/jmeter/results/$(basename "$OUT")"
exec jmeter -n -q /plans/docker.properties -t "/plans/$PLAN" \
  -l "$OUT/result.jtl" -j "$OUT/jmeter.log" -e -o "$OUT/report" "$@"
