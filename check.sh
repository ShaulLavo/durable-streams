#!/bin/sh
set -eu
if ! command -v cargo >/dev/null && command -v rustup >/dev/null; then
  export PATH="$(dirname "$(rustup which cargo)"):$PATH"
fi
cargo fmt --all --check
rustfmt --edition 2024 --check scripts/bare.rs
for features in '' alloc json sqlite json,sqlite server server,sqlite subscriptions,sqlite; do
  cargo test --quiet --locked --no-default-features --features "$features"
  cargo clippy --locked --no-default-features --features "$features" --all-targets -- -D warnings
done
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-default-features --no-deps
RUSTDOCFLAGS="-D warnings" cargo doc --locked --all-features --no-deps
cargo run --locked --example board --all-features
target=thumbv7em-none-eabi
out="${CARGO_TARGET_DIR:-target}/$target/release"
cargo build --locked --release --lib --target "$target" --no-default-features
rustc --edition=2024 --crate-type=staticlib -C panic=abort -O --target "$target" \
  --extern "durable_streams=$out/libdurable_streams.rlib" scripts/bare.rs -o "$out/bare.a"
cargo build --locked --release --lib --target "$target" --no-default-features --features json
cargo build --locked --release --lib --target "$target" --no-default-features --features server
cargo build --locked --release --lib --target "$target" --no-default-features --features subscriptions
