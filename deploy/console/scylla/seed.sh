#!/bin/sh
set -eu
host="${SCYLLA_HOST:-scylla}"
i=0
while [ "$i" -lt 60 ]; do
  if cqlsh "$host" -e "SELECT now() FROM system.local" >/dev/null 2>&1; then
    break
  fi
  i=$((i + 1))
  sleep 2
done
cqlsh "$host" -e "CREATE KEYSPACE IF NOT EXISTS app WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};"
cqlsh "$host" -e "CREATE TABLE IF NOT EXISTS app.readings (bucket int, id bigint, body text, PRIMARY KEY (bucket, id));"
{
  echo "USE app;"
  n=1
  while [ "$n" -le 4000 ]; do
    echo "INSERT INTO readings (bucket, id, body) VALUES (0, $n, 'reading-$n');"
    n=$((n + 1))
  done
} | cqlsh "$host"
echo "scylla app.readings seeded"
