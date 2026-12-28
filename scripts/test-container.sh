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

# Sends each line of the input as a command, and prints the answers on one line. There is no Redis
# client in the image, but bash can open a connection itself.
commands() {
    (echo "AUTH $token" && cat && echo QUIT) | docker exec --interactive "$name" bash -c '
        exec 3<> /dev/tcp/127.0.0.1/8089
        while read -r -a words; do
            printf "*%d\r\n" "${#words[@]}"
            for word in "${words[@]}"; do printf "$%d\r\n%s\r\n" "${#word}" "$word"; done
        done >&3
        timeout 5 cat <&3' | tr -d '\r' | tr '\n' ' '
}

expect() {
    if [ "$1" != "$2" ]; then
        echo "Expected \"$2\" but got \"$1\"" >&2
        exit 1
    fi
}

docker run --detach --name "$name" --volume "$name:/data" \
    --env TORTOISE_ADMIN_TOKEN="$token" "$1" > /dev/null
wait_until_healthy
expect "$(echo "SET a saved" | commands)" "+OK +OK +OK "

docker stop "$name" > /dev/null
code=$(docker inspect --format '{{.State.ExitCode}}' "$name")
if [ "$code" != 0 ]; then
    docker logs "$name"
    echo "The server ended with $code instead of stopping cleanly" >&2
    exit 1
fi

docker start "$name" > /dev/null
wait_until_healthy
expect "$(echo "GET a" | commands)" "+OK \$5 saved +OK "
echo "The container works"
