#!/bin/bash
set -euo pipefail
export CARGO_INCREMENTAL=0
repo=$(cd "$(dirname "$0")/.." && pwd -P)
cache="$(dirname "$repo")/.cache"
die() { echo "$*" >&2; exit 1; }

archive_only=false
if [[ ${1:-} == --archive-only ]]; then archive_only=true; shift; fi
[[ $# -le 1 ]] || die "Usage: $0 [--archive-only] [archive.zip]"
version=$(sed -n 's/^  "version": "\([0-9.]*\)",$/\1/p' "$repo/desktop/src-tauri/tauri.conf.json")
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "Invalid desktop version."
host=$(uname -m)
host=${host/x86_64/x64}
release=${LO2CIN4BT_RELEASE_DIR:-$cache/release}
archive=${1:-$release/lo2cin4bt-v$version-macos-$host.zip}
name=$(basename "$archive")
case "$name" in
    "lo2cin4bt-v$version-macos-arm64.zip") arch=arm64; machine=arm64 ;;
    "lo2cin4bt-v$version-macos-x64.zip") arch=x64; machine=x86_64 ;;
    *) die "Unexpected archive name or version: $name" ;;
esac
hash=$(shasum -a 256 "$archive")
[[ $(cat "$archive.sha256") == "${hash%% *}  $name" ]] || die "SHA-256 or filename mismatch."

scratch=$(mktemp -d "${TMPDIR:-/tmp}/lo2cin4bt.XXXXXXXX")
trap 'rm -rf "$scratch"' EXIT
root="$scratch/extracted"
unzip -Z1 "$archive" > "$scratch/names"
if grep -Ei '(^/|\\|(^|/)(\.{1,2}|\.git|\.venv|__pycache__|node_modules|outputs|records)(/|$)|\.(py[icodw]?|ipynb|whl)$|(^|/)(python(w|[0-9.]*)?|node(js)?|npm|uv)(\.exe)?$|(^|/)(\.env.*|pyproject\.toml|uv\.lock|\.python-version|pytest\.ini|requirements.*\.txt)$)' "$scratch/names"; then
    die "Unsafe path or unexpected runtime content."
fi
unzip -Z -l "$archive" > "$scratch/list"
if grep '^l' "$scratch/list"; then die "Unexpected symbolic link."; fi
unzip -q "$archive" -d "$root"
root=$(cd "$root" && pwd -P)
for path in lo2cin4bt engine_service_cli "Start lo2cin4bt.command" LICENSE README.txt plotter/web/dist/index.html \
    AGENTS.md docs/ai/AI_MANUAL_SKILL.md skills/lo2cin4bt-strategy-builder/SKILL.md \
    app/contracts/screenshot-bundle-v1.contract.json app/contracts/generated/op-registry-v1.json \
    backtester/contracts/runtime/{pit-data-v1,factor-table-v1,alpha-signal-v1}.schema.json \
    backtester/contracts/runtime/execution-capability-authority-v1.json \
    runtime_contracts/calendar_registry.json workspace/indicators/custom/dual_threshold.json; do
    [[ -f "$root/$path" && -s "$root/$path" ]] || die "Missing or empty $path"
done
[[ -d "$root/backtester/contracts/strategy/examples" ]] || die "Missing built-in examples."
[[ $(head -n 1 "$root/README.txt") == "lo2cin4bt v$version for macOS $arch" ]] || die "README version mismatch."
for binary in lo2cin4bt engine_service_cli; do
    [[ -x "$root/$binary" && $(file -b "$root/$binary") == "Mach-O 64-bit executable $machine"* ]] ||
        die "Expected an executable Mach-O $machine binary at $binary."
done
[[ -x "$root/Start lo2cin4bt.command" ]] || die "Finder launcher is not executable."
bash -n "$root/Start lo2cin4bt.command"
echo "Verified $name, SHA-256, Mach-O architecture, modes and portable content."
if [[ $archive_only == true || $host != "$arch" ]]; then
    echo "Archive checks only. Runtime verification requires a matching macOS host."
    exit 0
fi
[[ $(uname -s) == Darwin ]] || die "Run native verification on macOS."
# The Rust verifier starts --headless on a fresh port, checks /api/app/health
# and exercises the installed sibling engine, frontend, research CLI and CDP.
export CARGO_TARGET_DIR=${LO2CIN4BT_TAURI_TARGET_DIR:-$cache/tauri-target-v3}
cargo +1.96.0 run --manifest-path "$repo/desktop/src-tauri/Cargo.toml" --example verify_portable \
    --offline --locked -- "$root"
