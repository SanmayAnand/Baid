#!/usr/bin/env bash
# T28 acceptance: replay direct, cache-only and prefetch reads on each locality profile, check
# every report with Rust and Lean, and fail unless each profile meets its target.
# See bench/README.md. Usage: bench/t28.sh [--smoke] [profile...]
set -euo pipefail
cd "$(dirname "$0")/.."

smoke=
if [ "${1:-}" = --smoke ]; then smoke=1; shift; fi
[ $# -gt 0 ] || set -- uniform low medium high
command -v lean >/dev/null || { echo "lean is not on PATH (4.8.0, through elan)" >&2; exit 1; }
if [ -z "$smoke" ] && [ -n "$(git status --porcelain)" ]; then
  echo "uncommitted changes: measure a clean checkout" >&2
  exit 1
fi

export BAID_LOAD_NEO4J_URL="${BAID_LOAD_NEO4J_URL:-bolt://127.0.0.1:7687}"
export BAID_LOAD_NEO4J_PASSWORD="${BAID_LOAD_NEO4J_PASSWORD:-baid-dev-password}"
out="${OUT:-bench/raw/t28-$(git rev-parse --short HEAD)${smoke:+-smoke}}"
bench=target/release/memharness
lean=crates/memharness/tests/lean
pace=()
gate=(--require-target)
if [ -n "$smoke" ]; then
  pace=(--runs 1 --no-warmup --time-scale 0.005)
  gate=()
fi

cargo build --locked --release -p server --bin baid -p memharness --bin memharness
"$bench" datagen --scale small
"$bench" tracegen --scale small
"$bench" load --scale small --target bolt --verify

missed=()
for profile in "$@"; do
  name="small-s42-v1.$profile-s1-v1"
  report() { echo "$out/reports/$name-$1-bolt.json"; }
  for mode in off cache-only prefetch; do
    echo "== $profile, $mode"
    # The ${a[@]+...} form keeps an empty array legal under set -u in macOS's bash 3.2.
    "$bench" replay --scale small --trace "bench/traces/$name" --target bolt --mode "$mode" \
      --backend-version "${BACKEND_VERSION:-5.26}" --out "$out" ${pace[@]+"${pace[@]}"}
    "$bench" report --root "$out" --check "$(report "$mode")" >/dev/null
    lean --run "$lean/ReplayReport.lean" "$out" "$(report "$mode")"
  done
  "$bench" compare --root "$out" --off "$(report off)" --cache-only "$(report cache-only)" \
    >"$(report comparison)"
  "$bench" compare --root "$out" --off "$(report off)" --prefetch "$(report prefetch)" \
    ${gate[@]+"${gate[@]}"} >"$(report prefetch-comparison)" || missed+=("$profile")
  for pair in "cache-only comparison" "prefetch prefetch-comparison"; do
    lean --run "$lean/CacheComparison.lean" "$out" "$(report off)" \
      "$out" "$(report "${pair% *}")" "$(report "${pair#* }")"
  done
done

echo "Reports: $out/reports"
if [ ${#missed[@]} -gt 0 ]; then
  echo "T28 target not met: ${missed[*]}" >&2
  exit 1
fi
if [ -n "$smoke" ]; then echo "Smoke run finished. It measures nothing."; else echo "T28 target met: $*"; fi
