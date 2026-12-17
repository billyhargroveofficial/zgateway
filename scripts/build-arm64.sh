#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

chmod +x "$ROOT_DIR/scripts/zig-cc-arm64-musl.sh"

# Wrapper for C dependencies (rusqlite bundled sqlite3, ring) when cross-compiling via zig cc.
ZIG_AR="$ROOT_DIR/scripts/zig-ar.sh"
if [[ ! -x "$ZIG_AR" ]]; then
  cat > "$ZIG_AR" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exec zig ar "$@"
EOF
  chmod +x "$ZIG_AR"
fi

export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER="$ROOT_DIR/scripts/zig-cc-arm64-musl.sh"
export CC_aarch64_unknown_linux_musl="$ROOT_DIR/scripts/zig-cc-arm64-musl.sh"
export AR_aarch64_unknown_linux_musl="$ZIG_AR"
export CFLAGS_aarch64_unknown_linux_musl="-Os"

cargo build --release --target aarch64-unknown-linux-musl "$@"

BIN="$ROOT_DIR/target/aarch64-unknown-linux-musl/release/zgateway"
ls -lh "$BIN"
file "$BIN"
