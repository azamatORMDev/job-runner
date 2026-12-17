#!/usr/bin/env bash
set -u
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
exec python3 "$root/tests/acceptance.py" --load
