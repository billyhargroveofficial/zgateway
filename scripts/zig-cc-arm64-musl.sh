#!/usr/bin/env bash
set -euo pipefail

# Strip LLVM 4-part --target=aarch64-unknown-linux-musl passed by cc-rs;
# zig cc expects the 3-part target query `aarch64-linux-musl`.
args=()
skip_next=0
for arg in "$@"; do
  if [[ "$skip_next" -eq 1 ]]; then
    skip_next=0
    continue
  fi
  case "$arg" in
    --target=*) continue ;;
    -target|--target)
      skip_next=1
      continue
      ;;
    *) args+=("$arg") ;;
  esac
done

exec zig cc -target aarch64-linux-musl "${args[@]}"
