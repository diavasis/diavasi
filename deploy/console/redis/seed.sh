#!/bin/sh
set -eu
host="${REDIS_HOST:-redis}"
if redis-cli -h "$host" EXISTS docs | grep -q 1; then
  echo "redis streams docs and events are already seeded"
  exit 0
fi
i=1
while [ "$i" -le 40 ]; do
  redis-cli -h "$host" XADD docs "$i-0" path "docs/$i" >/dev/null
  i=$((i + 1))
done
i=1
while [ "$i" -le 30 ]; do
  redis-cli -h "$host" XADD events "$i-0" kind audit body "event-$i" >/dev/null
  i=$((i + 1))
done
echo "redis streams docs and events are seeded"
