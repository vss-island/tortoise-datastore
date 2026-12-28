#!/usr/bin/env bash
# Checks a container image: it becomes healthy, saves a value, stops cleanly, and still has
# the value after a restart. Usage: scripts/test-container.sh IMAGE
set -euo pipefail

name="tortoise-test-$$"
token=$(openssl rand -hex 32)
cleanup() {
    docker rm --force "$name" > /dev/null 2>&1 || true
    docker volume rm "$name" > /dev/null 2>&1 || true
}
trap cleanup EXIT

wait_until_healthy() {
    for _ in $(seq 60); do
        [ "$(docker inspect --format '{{.State.Health.Status}}' "$name")" = healthy ] && return
        sleep 1
    done
    docker logs "$name"
    echo "The container did not become healthy" >&2
    exit 1
}

# Runs curl inside the container, so the test needs no free port.
request() {
    docker exec "$name" curl -fsS -H "Authorization: Bearer $token" \
        "http://127.0.0.1:8088$1" "${@:2}"
}

docker run --detach --name "$name" --volume "$name:/data" \
    --env TORTOISE_ADMIN_TOKEN="$token" "$1" > /dev/null
wait_until_healthy
request /kv/a -X PUT -d saved

docker stop "$name" > /dev/null
code=$(docker inspect --format '{{.State.ExitCode}}' "$name")
if [ "$code" != 0 ]; then
    docker logs "$name"
    echo "The server ended with $code instead of stopping cleanly" >&2
    exit 1
fi

docker start "$name" > /dev/null
wait_until_healthy
[ "$(request /kv/a)" = saved ]
echo "The container works"
