#!/usr/bin/env bash
# Run PCSM and the Python E2E tests in Docker, attached to the network of a
# running local topology, so the host needs neither /etc/hosts entries nor a
# Python environment (useful on macOS).
#
# Usage:
#   hack/e2e/run.sh rs|sh [pytest args...]
#
# Examples:
#   MONGO_IMAGE=mongo MONGO_VERSION=8.0 ./hack/rs/run.sh   # MongoDB Community
#   hack/e2e/run.sh rs tests/test_users_roles.py
#   hack/e2e/run.sh sh tests/test_users_roles.py -k password
#
# Extra PCSM server flags go in PCSM_ARGS. The PCSM container is removed on exit.

set -euo pipefail

usage() {
    echo "Usage: $0 rs|sh [pytest args...]" >&2
}

if (($# < 1)); then
    usage
    exit 1
fi

topology=$1
shift

case "$topology" in
    rs)
        network=rs_default
        source_uri=mongodb://rs00:30000
        target_uri=mongodb://rs10:30100
        ;;
    sh)
        # Inside the network the target mongos listens on 27017, not 29017.
        network=s1_default
        source_uri=mongodb://src-mongos:27017
        target_uri=mongodb://tgt-mongos:27017
        ;;
    *)
        usage
        exit 1
        ;;
esac

if ! docker network inspect "$network" >/dev/null 2>&1; then
    echo "Network $network not found: start the topology first (hack/$topology/run.sh)" >&2
    exit 1
fi

root=$(cd "$(dirname "$0")/../.." && pwd)
container=pcsm-e2e

echo "Building pcsm:dev and pcsm-e2e-pytest:dev"
docker build -q -f "$root/hack/ha/Dockerfile" -t pcsm:dev "$root" >/dev/null
docker build -q -f "$root/hack/e2e/Dockerfile" -t pcsm-e2e-pytest:dev "$root/hack/e2e" >/dev/null

docker rm -f "$container" >/dev/null 2>&1 || true
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT

# shellcheck disable=SC2086 # PCSM_ARGS is a list of flags.
docker run -d --name "$container" --network "$network" pcsm:dev \
    --source="$source_uri" --target="$target_uri" \
    --listen-host=0.0.0.0 --port=2242 --reset-state --log-level=debug \
    ${PCSM_ARGS:-} >/dev/null

# /metrics answers on every role; /status does not (see ha/README.md).
for _ in $(seq 1 60); do
    if docker exec "$container" wget -qO /dev/null http://localhost:2242/metrics 2>/dev/null; then
        break
    fi
    sleep 0.5
done

set +e
docker run --rm --network "$network" \
    -v "$root/tests:/work/tests:ro" \
    -e TEST_SOURCE_URI="$source_uri" \
    -e TEST_TARGET_URI="$target_uri" \
    -e TEST_PCSM_URL="http://$container:2242" \
    -e PYTHONDONTWRITEBYTECODE=1 \
    pcsm-e2e-pytest:dev -p no:cacheprovider "${@:-tests}"
status=$?
set -e

if ((status != 0)); then
    echo "PCSM log tail:" >&2
    docker logs --tail 50 "$container" >&2 || true
fi

exit "$status"
