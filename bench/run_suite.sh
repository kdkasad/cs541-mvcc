#!/bin/sh
set -eux
cd "$(dirname "$0")/.."
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
    echo "working tree has uncommitted changes; commit them first" >&2
    exit 1
fi
commit=$(git rev-parse --short HEAD)
out="results/$(date +%Y-%m-%d)-$commit"
mkdir -p "$out"
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release >/dev/null
cmake --build build-release -j --target cs541_mvcc_suite >/dev/null
{
    echo "commit: $(git rev-parse HEAD)"
    echo "command: cs541_mvcc_suite ${1:-all} ${2:-3}"
    echo "started: $(date -Is)"
    echo "nproc: $(nproc)"
    echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
    echo "uptime before: $(uptime)"
} > "$out/meta.txt"
build-release/cs541_mvcc_suite "${1:-all}" "${2:-3}" > "$out/suite.csv"
{
    echo "finished: $(date -Is)"
    echo "uptime after: $(uptime)"
} >> "$out/meta.txt"
echo "$out"
