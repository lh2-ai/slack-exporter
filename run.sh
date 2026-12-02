#!/usr/bin/env bash
# Run the UI with plain python3 (3.9+, standard library only). No Docker needed.
#   ./run.sh                         -> http://127.0.0.1:8781
#   DATA_DIR=/data/slack ./run.sh    -> keep exports somewhere else
set -euo pipefail
cd "$(dirname "$0")"
PY="${PYTHON:-}"
if [ -z "$PY" ]; then
  for c in python3.12 python3.11 python3.10 python3.9 python3; do
    if command -v "$c" >/dev/null 2>&1 && "$c" -c 'import sys; sys.exit(sys.version_info < (3, 9))'; then PY="$c"; break; fi
  done
fi
[ -n "$PY" ] || { echo "needs python 3.9 or newer" >&2; exit 1; }
exec "$PY" app.py
