#!/bin/sh
# Applies the schema once the whole ring is up, then waits until every node
# agrees on it.
set -eu

host="${CASSANDRA_HOST:-cassandra}"
expected_nodes="${CASSANDRA_NODES:-3}"

echo "Waiting for $expected_nodes Cassandra nodes at $host ..."
until [ "$(cqlsh "$host" --no-color -e 'SELECT peer FROM system.peers;' 2>/dev/null | grep -cE '^ *[0-9a-f.:]+ *$')" -ge "$((expected_nodes - 1))" ]; do
  sleep 5
done

cqlsh "$host" --request-timeout=60 -f /schema/schema.cql

until [ "$(cqlsh "$host" --no-color -e 'SELECT schema_version FROM system.peers;' | grep -E '^ *[0-9a-f-]{36} *$' | sort -u | wc -l)" -eq 1 ]; do
  echo "Waiting for schema agreement ..."
  sleep 3
done

cqlsh "$host" -e 'DESCRIBE KEYSPACE wikistream;' | grep -E '^CREATE (KEYSPACE|TABLE)'
echo "Cassandra schema is in place."
