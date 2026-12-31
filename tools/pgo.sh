#!/bin/sh
# PGO recipe for bloody_feather.
# Usage: [OPT=3] tools/pgo.sh [CORPUS.csv] [OUT_DIR]
#   OPT=z builds a size-optimized PGO binary (~360 KiB), OPT=3 a speed-oriented one.
#   1. builds an instrumented binary (--pgo generate)
#   2. runs it over the corpus at two thread counts to collect profiles
#   3. merges .profraw with the compiler's llvm-profdata
#   4. builds the final binary with --pgo use
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
CORPUS=${1:-/tmp/c2f/big.csv}
OUT=${2:-/tmp/bloody_feather-pgo}
BLOOD=${BLOOD:-blood}
OPT=${OPT:-3}

mkdir -p "$OUT"
rm -f "$OUT"/*.profraw "$OUT/merged.profdata" 2>/dev/null || true

echo "1/4 instrumented build"
( cd "$ROOT" && "$BLOOD" build --release --opt "$OPT" --lto full --pgo "generate=$OUT" -o "$OUT/bloody_feather_pgo" )

echo "2/4 training run: $CORPUS"
"$OUT/bloody_feather_pgo" --force --quiet -j 4 "$CORPUS" "$OUT/out_j4.feather"
"$OUT/bloody_feather_pgo" --force --quiet -j 1 "$CORPUS" "$OUT/out_j1.feather"

echo "3/4 merge profiles"
if command -v llvm-profdata >/dev/null 2>&1; then
  PROFDATA=llvm-profdata
elif command -v xcrun >/dev/null 2>&1 && xcrun --find llvm-profdata >/dev/null 2>&1; then
  PROFDATA=$(xcrun --find llvm-profdata)
else
  echo "llvm-profdata not found (install LLVM or Xcode CLT)" >&2
  exit 1
fi
"$PROFDATA" merge -o "$OUT/merged.profdata" "$OUT"/*.profraw

echo "4/4 optimized build"
( cd "$ROOT" && "$BLOOD" build --release --opt "$OPT" --lto full --pgo "use=$OUT/merged.profdata" -o "$OUT/bloody_feather" )
ls -l "$OUT/bloody_feather"
echo "PGO binary: $OUT/bloody_feather"
