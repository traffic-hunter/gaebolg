#!/usr/bin/env bash
# Starts the server image, connects a STOMP client to it, reads its monitor with the image
# of the command-line tool, and stops it.
#
# Usage: scripts/smoke-test-images.sh <server image> <tool image>
set -euo pipefail

server_image="$1"
cli_image="$2"
name="gaebolg-smoke-$$"
token=smoke-test
stopped=""

cleanup() {
  if [ -z "${stopped}" ]; then
    docker logs "${name}" || true
  fi
  docker rm --force "${name}" >/dev/null 2>&1 || true
  docker network rm "${name}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network create "${name}" >/dev/null
# The settings go in with docker cp, which also works when Docker runs on another machine.
docker create --name "${name}" --network "${name}" --publish 127.0.0.1::61613 \
  "${server_image}" -config /gaebolg.yml >/dev/null
settings="$(mktemp)"
printf 'monitor:\n  addr: ":7777"\n  token: %s\n' "${token}" >"${settings}"
chmod 644 "${settings}"
docker cp "${settings}" "${name}:/gaebolg.yml" >/dev/null
rm -f "${settings}"
docker start "${name}" >/dev/null

address="$(docker port "${name}" 61613/tcp | head -n 1)"
port="${address##*:}"

# connect sends CONNECT and prints the first line of the answer.
connect() {
  local line
  exec 3<>"/dev/tcp/127.0.0.1/${port}" || return 1
  printf 'CONNECT\naccept-version:1.2\nhost:localhost\n\n\0' >&3
  IFS= read -r -t 5 line <&3 || return 1
  exec 3>&-
  echo "${line%$'\r'}"
}

answer=""
for _ in $(seq 1 30); do
  if answer="$(connect 2>/dev/null)" && [ -n "${answer}" ]; then
    break
  fi
  sleep 1
done
if [ "${answer}" != CONNECTED ]; then
  echo "the server answered CONNECT with '${answer}', not CONNECTED" >&2
  exit 1
fi
echo "the server answered CONNECT"

docker run --rm --network "${name}" --env GAEBOLG_MONITOR_TOKEN="${token}" \
  "${cli_image}" monitor --addr "${name}:7777" --once

docker stop -t 15 "${name}" >/dev/null
code="$(docker inspect --format '{{.State.ExitCode}}' "${name}")"
if [ "${code}" != 0 ]; then
  echo "the server exited with ${code} after SIGTERM" >&2
  exit 1
fi
stopped=yes
echo "the server stopped cleanly"
