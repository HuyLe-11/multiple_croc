#!/usr/bin/env bash
# macOS / Linux launcher.  Ví dụ:
#   ./run.sh init
#   ./run.sh relay-b
#   ./run.sh receiver --slot r1
set -euo pipefail
cd "$(dirname "$0")"
PY="$(command -v python3 || command -v python || true)"
[[ -n "$PY" ]] || { echo "Chưa cài Python 3"; exit 1; }
"$PY" -c "import psutil" 2>/dev/null || "$PY" -m uv pip install --user psutil
exec "$PY" -u bench_real.py "$@"
