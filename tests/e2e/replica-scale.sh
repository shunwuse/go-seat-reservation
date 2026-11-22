#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

mode=${1:-gateway}
export SEAT_SCALE_TRANSPORT=${2:-ws}
case "$mode" in
  gateway|inventory|reservation|mixed) ;;
  *) echo "usage: $0 [gateway|inventory|reservation|mixed] [ws|graphql]" >&2; exit 2 ;;
esac
if [[ $# -gt 2 || ( "$SEAT_SCALE_TRANSPORT" != ws && "$SEAT_SCALE_TRANSPORT" != graphql ) ]]; then
  echo "usage: $0 [gateway|inventory|reservation|mixed] [ws|graphql]" >&2
  exit 2
fi

tmp=$(mktemp -d)
export SEAT_SCALE_PROJECT="go-seat-reservation-scale-check-$(date +%s)-$$"
export SEAT_SCALE_OVERRIDE="$tmp/isolated.yml"
project=$SEAT_SCALE_PROJECT
cat > "$SEAT_SCALE_OVERRIDE" <<EOF
services:
  go-seat-reservation-db:
    container_name: $project-db
  go-seat-reservation-inventory:
    image: $project-inventory:local
  go-seat-reservation-bookings:
    image: $project-bookings:local
  go-seat-reservation-gateway:
    image: $project-gateway:local
  go-seat-reservation-proxy:
    container_name: $project-proxy
    ports: !override ["127.0.0.1::8080"]
networks:
  go-seat-reservation-backend:
    name: $project-backend
volumes:
  go-seat-reservation-db-data:
    name: $project-data
EOF

compose=(docker compose -p "$project" -f docker-compose.yml)
if [[ "$SEAT_SCALE_TRANSPORT" == graphql ]]; then
  compose+=(-f compose.subscriptions.yml)
fi
compose+=(-f "$SEAT_SCALE_OVERRIDE")
if [[ "$mode" == mixed ]]; then
  export SEAT_SCALE_PROBES="$tmp/probes.yml"
  cat > "$SEAT_SCALE_PROBES" <<EOF
services:
  go-seat-reservation-proxy:
    ports: ["127.0.0.1::50051", "127.0.0.1::50052"]
EOF
  compose+=(-f "$SEAT_SCALE_PROBES")
elif [[ "$mode" != gateway ]]; then
  # Direct gRPC is reachable only on random loopback ports in this test stack.
  service=inventory
  port=50051
  if [[ "$mode" == reservation ]]; then
    service=bookings
    port=50052
  fi
  export SEAT_SCALE_PROBES="$tmp/probes.yml"
  cat > "$SEAT_SCALE_PROBES" <<EOF
services:
  go-seat-reservation-$service:
    ports: ["127.0.0.1::$port"]
  go-seat-reservation-proxy:
    ports: ["127.0.0.1::$port"]
EOF
  compose+=(-f "$SEAT_SCALE_PROBES")
fi

cleanup() {
  local result=$?
  if (( result != 0 )); then
    "${compose[@]}" logs --tail=15 >&2 || true
  fi
  "${compose[@]}" down -v >&2 || result=1
  docker image rm "$project-inventory:local" "$project-bookings:local" "$project-gateway:local" >/dev/null 2>&1 || true
  rm -rf -- "$tmp"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" up --build --wait --wait-timeout 60
export SEAT_SCALE_URL="http://$("${compose[@]}" port go-seat-reservation-proxy 8080)"
curl -fsS --max-time 3 --retry 8 --retry-delay 1 "$SEAT_SCALE_URL/" >/dev/null
case "$mode" in
  inventory)
    export SEAT_SCALE_INVENTORY_PROXY="$("${compose[@]}" port go-seat-reservation-proxy 50051)"
    go test -v -count=1 ./tests/e2e -run '^TestInventoryScale$'
    ;;
  reservation)
    export SEAT_SCALE_RESERVATION_PROXY="$("${compose[@]}" port go-seat-reservation-proxy 50052)"
    go test -v -count=1 ./tests/e2e -run '^TestReservationScale$'
    ;;
  mixed)
    export SEAT_SCALE_INVENTORY_PROXY="$("${compose[@]}" port go-seat-reservation-proxy 50051)"
    export SEAT_SCALE_RESERVATION_PROXY="$("${compose[@]}" port go-seat-reservation-proxy 50052)"
    go test -v -count=1 ./tests/e2e -run '^TestMixedReplicaFailover$'
    ;;
  gateway)
    node tests/e2e/gateway-scale.mjs
    ;;
esac
