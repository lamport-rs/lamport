#!/bin/sh
# Starts PostgreSQL inside the container, waits for it, and then runs Lamport on it, with
# the ports and the settings the connector's test fixture gives a server (AXONIQ_AXONSERVER_*).
set -eu

export POSTGRES_USER=lamport POSTGRES_PASSWORD=lamport POSTGRES_DB=events
docker-entrypoint.sh postgres -c listen_addresses=127.0.0.1 >/var/log/postgres.log 2>&1 &
until pg_isready -h 127.0.0.1 -U lamport -d events -q; do sleep 0.2; done

export LAMPORT_DATABASE_URL="postgres://lamport:lamport@127.0.0.1:5432/events"
export LAMPORT_HTTP_PORT=8024
export LAMPORT_GRPC_PORT=8124
export LAMPORT_NODE_NAME="${AXONIQ_AXONSERVER_NAME:-axonserver}"
export LAMPORT_HOST_NAME="${AXONIQ_AXONSERVER_HOSTNAME:-localhost}"
export LAMPORT_LOG_LEVEL="${LAMPORT_LOG_LEVEL:-info}"

access="$(echo "${AXONIQ_AXONSERVER_ACCESSCONTROL_ENABLED:-false}" | tr '[:upper:]' '[:lower:]')"
if [ "$access" = "true" ]; then
  export LAMPORT_ACCESS_TOKEN="${AXONIQ_AXONSERVER_ACCESSCONTROL_TOKEN:?}"
  export LAMPORT_ADMIN_TOKEN="${AXONIQ_AXONSERVER_ACCESSCONTROL_ADMIN_TOKEN:-$LAMPORT_ACCESS_TOKEN}"
fi

exec lamport
