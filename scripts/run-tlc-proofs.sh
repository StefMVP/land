#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TLC_PIN="$ROOT/proofs/tlc.json"

read_pin_field() {
  local field="$1"
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$TLC_PIN" "$field"
}

verify_jar_sha256() {
  local path="$1"
  local expected="$2"
  local actual
  actual="$(sha256sum "$path" | awk '{print $1}')"
  if [ "$actual" != "$expected" ]; then
    echo "FAIL: sha256 mismatch for $path (got $actual, expected $expected)" >&2
    return 1
  fi
}

resolve_jar() {
  local default_jar="$HOME/.cache/land/tla2tools.jar"
  local fleet_jar="$HOME/.cache/fleet/tla2tools.jar"
  local expected_sha
  expected_sha="$(read_pin_field sha256)"

  if [ -n "${TLA2TOOLS_JAR:-}" ]; then
    if [ ! -f "$TLA2TOOLS_JAR" ]; then
      echo "tla2tools.jar not found at $TLA2TOOLS_JAR" >&2
      exit 1
    fi
    printf '%s\n' "$TLA2TOOLS_JAR"
    return 0
  fi

  if [ -f "$default_jar" ]; then
    verify_jar_sha256 "$default_jar" "$expected_sha"
    printf '%s\n' "$default_jar"
    return 0
  fi

  if [ -f "$fleet_jar" ]; then
    verify_jar_sha256 "$fleet_jar" "$expected_sha"
    printf '%s\n' "$fleet_jar"
    return 0
  fi

  local url
  url="$(read_pin_field url)"
  mkdir -p "$(dirname "$default_jar")"
  local tmp_jar="${default_jar}.tmp.$$"
  curl -fsSL "$url" -o "$tmp_jar"
  verify_jar_sha256 "$tmp_jar" "$expected_sha" || { rm -f "$tmp_jar"; exit 1; }
  mv "$tmp_jar" "$default_jar"
  printf '%s\n' "$default_jar"
}

JAR="$(resolve_jar)"
TMP_META="$(mktemp -d)"
trap 'rm -rf "$TMP_META"' EXIT

java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -deadlock -metadir "$TMP_META/land_safe" \
  -config "$ROOT/proofs/LandQueue.cfg" \
  "$ROOT/proofs/LandQueue.tla"

if java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -deadlock -metadir "$TMP_META/land_unsafe" \
  -config "$ROOT/proofs/LandQueue_unsafe.cfg" \
  "$ROOT/proofs/LandQueue.tla" >/dev/null 2>&1; then
  echo "FAIL: LandQueue_unsafe.cfg must violate NoLandWithoutReceipt" >&2
  exit 1
fi
echo "PASS: LandQueue safe holds and LandQueue_unsafe produces counterexample"

java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -deadlock -metadir "$TMP_META/deploy_safe" \
  -config "$ROOT/proofs/DeployEngine.cfg" \
  "$ROOT/proofs/DeployEngine.tla"

if java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -deadlock -metadir "$TMP_META/deploy_unsafe" \
  -config "$ROOT/proofs/DeployEngine_unsafe.cfg" \
  "$ROOT/proofs/DeployEngine.tla" >/dev/null 2>&1; then
  echo "FAIL: DeployEngine_unsafe.cfg must violate NoReleaseWithoutManifest" >&2
  exit 1
fi
echo "PASS: DeployEngine safe holds and DeployEngine_unsafe produces counterexample"
