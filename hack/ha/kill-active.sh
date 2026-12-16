#!/usr/bin/env bash
# PCSM failover drill: find the ACTIVE instance and hard-kill its container,
# then (by default) restart it after a short delay. The restarted container
# is a fresh PCSM instance (new instanceId) that can compete for the lease.
#
# Usage: ./hack/ha/kill-active.sh [SECONDS] [--no-restart]
#   SECONDS       delay before restarting the killed instance (default 5)
#   --no-restart  leave the instance stopped
#
# PCSM failover waits for lease expiry (10s after the last renewal by default),
# then acquisition and checkpoint restore. A short restart delay can return the
# killed container before another instance becomes ACTIVE; even a longer delay
# does not guarantee a PCSM failover. The script does not wait for or verify one.

set -euo pipefail

DELAY=5
RESTART=true

for arg in "$@"; do
    case "$arg" in
        --no-restart) RESTART=false ;;
        '' | *[!0-9]*)
            echo "Unknown argument: $arg" >&2
            echo "Usage: $0 [SECONDS] [--no-restart]" >&2
            exit 1
            ;;
        *) DELAY="$arg" ;;
    esac
done

# Parallel arrays (portable to macOS bash 3.2, which lacks associative arrays).
PORTS=(2242 2243 2244)
CONTAINERS=(pcsm0 pcsm1 pcsm2)

for i in "${!PORTS[@]}"; do
    port="${PORTS[$i]}"
    body=$(curl -s --max-time 2 "http://localhost:${port}/status" 2>/dev/null || true)
    [[ -z "$body" ]] && continue

    role=$(jq -r '.role // ""' <<<"$body" 2>/dev/null || echo "")
    if [[ "$role" == "ACTIVE" ]]; then
        c="${CONTAINERS[$i]}"
        id=$(jq -r '.me.instanceId // "?"' <<<"$body")
        echo "Killing ACTIVE: $c (port $port, $id)"
        docker kill -s KILL "$c" >/dev/null

        if [[ "$RESTART" != "true" ]]; then
            echo "Killed (left stopped). Watch the PCSM failover: ./hack/ha/status-group.sh"
            exit 0
        fi

        echo "Killed. Restarting $c in ${DELAY}s..."
        sleep "$DELAY"
        docker start "$c" >/dev/null
        echo "Restarted $c. Watch the PCSM group: ./hack/ha/status-group.sh"
        exit 0
    fi
done

echo "No ACTIVE instance found among ports 2242-2244." >&2
exit 1
