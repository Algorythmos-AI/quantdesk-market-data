#!/usr/bin/env bash
# The capacity benchmark in a Linux container with the service's limits, with other containers' CPU load beside it.
#   tests/bench/run_capacity.sh [--cpus 3.5] [--memory 2g] [--load-cores 1.0] -- <tape_capacity.py arguments>
# Needs a Docker daemon (Linux, or a VM on a Mac). Numbers from another CPU than the host's carry as ratios only.
set -euo pipefail
cd "$(dirname "$0")/../.."
CPUS=3.5; MEM=2g; LOAD=1.0; IMAGE=qd-md-tape-capacity:local
while [[ $# -gt 0 ]]; do case "$1" in
  --cpus) CPUS=$2; shift 2;; --memory) MEM=$2; shift 2;; --load-cores) LOAD=$2; shift 2;; --) shift; break;;
  *) break;; esac; done
core=${QD_CORE_DIR:-../quantdesk-core}; sha=$(cat CORE_SHA)  # any checkout of quantdesk-core: CORE_SHA is archived
ctx=$(mktemp -d)  # its own build context: the image's .dockerignore leaves tests/ and scripts/ out, as it must
trap 'rm -rf "$ctx"; docker rm -f qd-capacity-load >/dev/null 2>&1 || true' EXIT
mkdir -p "$ctx/.core" "$ctx/tests" && git -C "$core" archive "$sha" | tar -x -C "$ctx/.core"
cp -R requirements.txt src scripts "$ctx/" && cp -R tests/bench "$ctx/tests/"
docker build -q -f tests/bench/Dockerfile -t "$IMAGE" "$ctx" >/dev/null
if [[ "$LOAD" != "0" ]]; then  # the host's other containers at the open: busy loops capped at LOAD cores in all
  docker run -d --rm --name qd-capacity-load --cpus "$LOAD" --entrypoint python "$IMAGE" -c \
    'import multiprocessing as m
def spin():
    while True: pass
[m.Process(target=spin).start() for _ in range(4)]' >/dev/null
fi
docker run --rm --cpus "$CPUS" --memory "$MEM" --memory-swap "$MEM" --tmpfs /tmp:size=64m "$IMAGE" --out /app/out "$@"
