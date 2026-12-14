#!/usr/bin/env bash
set -euo pipefail

PORT="${1:-${PORT:-8080}}"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="$PROJECT_ROOT/out"

if [ ! -d "$OUT_DIR" ]; then
  "$PROJECT_ROOT/scripts/build.sh"
fi

echo "[RUN] Iniciando LSDFS Cloud Engine en puerto $PORT ..."
exec java -cp "$OUT_DIR" lsdfs.Main "$PORT" "$PROJECT_ROOT"
