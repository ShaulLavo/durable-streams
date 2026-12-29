#!/bin/sh
set -eu
if ! command -v cargo >/dev/null && command -v rustup >/dev/null; then
  export PATH="$(dirname "$(rustup which cargo)"):$PATH"
fi
if [ "$(uname -s)" = Darwin ]; then
  # Homebrew rustup can launch rust-objcopy without its matching LLVM library.
  export DYLD_FALLBACK_LIBRARY_PATH="$(rustc --print sysroot)/lib:${DYLD_FALLBACK_LIBRARY_PATH:-}"
fi
exec "$@"
