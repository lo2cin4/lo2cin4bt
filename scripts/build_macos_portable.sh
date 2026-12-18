#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0

die() { echo "$*" >&2; exit 1; }
arch=
target=
while (($#)); do
    case "$1" in
        --arch) arch=$2; shift 2 ;;
        --target) target=$2; shift 2 ;;
        *) die "Usage: $0 [--arch arm64|x64] [--target aarch64-apple-darwin|x86_64-apple-darwin]" ;;
    esac
done
[[ $(uname -s) == Darwin ]] || die "Run this build on macOS."
if [[ -z $arch ]]; then
    case "$target" in
        aarch64-apple-darwin) arch=arm64 ;;
        x86_64-apple-darwin) arch=x64 ;;
        '') arch=$(uname -m); arch=${arch/x86_64/x64} ;;
    esac
fi
case "$arch" in
    arm64) triple=aarch64-apple-darwin ;;
    x64) triple=x86_64-apple-darwin ;;
    *) die "Expected arm64 or x64." ;;
esac
[[ -z $target || $target == "$triple" ]] || die "Target does not match $arch."

version=$(node -p 'require("./desktop/src-tauri/tauri.conf.json").version')
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "Expected a stable release version."
[[ $(node -p 'require("./plotter/web/package.json").version') == "$version" ]] || die "Frontend version mismatch."
core=rust/lo2cin4bt_core/Cargo.toml
desktop=desktop/src-tauri/Cargo.toml
for manifest in "$core" "$desktop"; do
    [[ $(awk -F '"' '/^version[[:space:]]*=/ {print $2; exit}' "$manifest") == "$version" ]] ||
        die "Version mismatch in $manifest."
done

cache="$(cd .. && pwd)/.cache"
core_target=${LO2CIN4BT_RUST_TARGET_DIR:-$cache/rust-target-v3}
desktop_target=${LO2CIN4BT_TAURI_TARGET_DIR:-$cache/tauri-target-v3}
release=${LO2CIN4BT_RELEASE_DIR:-$cache/release}
npm_config_offline=true npm --prefix plotter/web run build
flags=(--target "$triple" --release --offline --locked)
CARGO_TARGET_DIR="$core_target" cargo +1.96.0 build --manifest-path "$core" --bin engine_service_cli "${flags[@]}"
CARGO_TARGET_DIR="$desktop_target" cargo +1.96.0 build --manifest-path "$desktop" --bin lo2cin4bt-desktop "${flags[@]}"

mkdir -p "$release"
release=$(cd "$release" && pwd)
scratch=$(mktemp -d "$release/build.XXXXXXXX")
trap 'rm -rf "$scratch"' EXIT
stage="$scratch/product"
mkdir -p "$stage/plotter/web"
install -m 755 "$desktop_target/$triple/release/lo2cin4bt-desktop" "$stage/lo2cin4bt"
install -m 755 "$core_target/$triple/release/engine_service_cli" "$stage/engine_service_cli"
cat > "$stage/Start lo2cin4bt.command" <<'LAUNCH'
#!/bin/bash
set -e
cd "$(dirname "$0")"
exec ./lo2cin4bt "$@"
LAUNCH
chmod 755 "$stage/Start lo2cin4bt.command"
cp -R plotter/web/dist "$stage/plotter/web/"
cp LICENSE "$stage/"

# Only reviewed, tracked resources may enter the user's workspace.
git ls-files -z -- app/contracts backtester/contracts runtime_contracts workspace/indicators/custom > "$scratch/resources"
while IFS= read -r -d '' path; do
    case "$path" in
        workspace/*.json) ;;
        workspace/*) continue ;;
        *.json|*.yaml|*.yml|*.md) ;;
        *) continue ;;
    esac
    mkdir -p "$stage/$(dirname "$path")"
    cp "$path" "$stage/$path"
done < "$scratch/resources"

mkdir -p "$stage/docs/ai" "$stage/skills/lo2cin4bt/references"
cp scripts/portable-ai/AGENTS.md.in "$stage/AGENTS.md"
cp scripts/portable-ai/docs/ai/AI_MANUAL_SKILL.md.in "$stage/docs/ai/AI_MANUAL_SKILL.md"
for skill in lo2cin4bt lo2cin4bt-strategy-builder lo2cin4bt-backtesting lo2cin4bt-performance-analysis; do
    guide="skills/$skill/SKILL.md"
    mkdir -p "$stage/skills/$skill" "$stage/.agents/skills/$skill"
    cp "scripts/portable-ai/$guide.in" "$stage/$guide"
    {
        sed -n '1,/^---$/p' "$stage/$guide"
        printf '\nRead [the full skill](../../../%s) and [the workspace instructions](../../../AGENTS.md) before proceeding.\n' "$guide"
    } > "$stage/.agents/$guide"
done
for ref in quant-interpretation-risks strategy-identity-and-summary strategy-config-fields; do
    cp "skills/lo2cin4bt/references/$ref.md" "$stage/skills/lo2cin4bt/references/"
done
cat > "$stage/README.txt" <<GUIDE
lo2cin4bt v$version for macOS $arch

Use arm64 for Apple Silicon and x64 for Intel. Extract the entire ZIP into a new writable folder.
Double-click Start lo2cin4bt.command in Finder or run ./lo2cin4bt from this folder.
If Gatekeeper blocks the first launch, verify the source and SHA-256 before continuing.
Right-click the launcher and choose Open, or use System Settings > Privacy & Security > Open Anyway.
Only in this trusted, freshly extracted folder, you can also run xattr -cr . in Terminal.
This removes all extended attributes recursively. Never run it in Downloads or your home folder.
The Rust desktop and engine need no Python or Node.js. Screenshots use Edge, Chrome or Chromium.
Try Factor & ML Research offline. For IDE research, read AGENTS.md and run ./lo2cin4bt --help.

Apple Silicon 請用 arm64，Intel 請用 x64。完整解壓縮至新的可寫入資料夾，雙擊 Start lo2cin4bt.command。
若 Gatekeeper 阻擋，請先核實來源及 SHA-256，再按右鍵選「打開」，或在「系統設定」的「隱私權與安全性」選「強制打開」。
亦可只在剛解壓縮且可信的資料夾執行 xattr -cr .，這會遞迴清除所有延伸屬性。
毋須安裝 Python 或 Node.js。可在「因子與 ML 研究」使用離線範例。
GUIDE

# Explicit top-level names keep ZIP paths compatible with the in-place updater.
zip="lo2cin4bt-v$version-macos-$arch.zip"
(cd "$stage" && zip -q -X -r "$scratch/$zip" .agents *)
(cd "$scratch" && shasum -a 256 "$zip" > "$zip.sha256")
bash scripts/verify_macos_portable.sh --archive-only "$scratch/$zip"
mv "$scratch/$zip" "$scratch/$zip.sha256" "$release/"
echo "$release/$zip"
