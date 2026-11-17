#!/bin/sh
set -eu

: "${INVENTORY_DB_PASSWORD:?set INVENTORY_DB_PASSWORD}"
: "${RESERVATION_DB_PASSWORD:?set RESERVATION_DB_PASSWORD}"

psql -X -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=inventory_password="$INVENTORY_DB_PASSWORD" \
  --set=reservation_password="$RESERVATION_DB_PASSWORD" <<'SQL'
CREATE ROLE inventory LOGIN PASSWORD :'inventory_password';
CREATE ROLE reservation LOGIN PASSWORD :'reservation_password';
CREATE DATABASE inventory_db OWNER inventory;
CREATE DATABASE reservation_db OWNER reservation;
REVOKE CONNECT ON DATABASE inventory_db, reservation_db FROM PUBLIC;
SQL

apply_migrations() {
  database=$1
  owner=$2
  directory=$3
  for migration in "$directory"/*.sql; do
    psql -X -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$database" \
      --command "SET ROLE $owner" --file "$migration"
  done
}

apply_migrations inventory_db inventory /opt/project-db/inventory
apply_migrations reservation_db reservation /opt/project-db/reservation
