#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="$PROJECT_ROOT/out"

rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"

echo "[BUILD] Compilando fuentes Java en $OUT_DIR ..."
find "$PROJECT_ROOT/src/main/java" -name "*.java" > "$OUT_DIR/sources.txt"
javac -encoding UTF-8 -d "$OUT_DIR" @"$OUT_DIR/sources.txt"
rm -f "$OUT_DIR/sources.txt"
echo "[BUILD] Compilacion completada correctamente."
