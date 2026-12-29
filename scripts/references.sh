#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
refs="${XDG_CACHE_HOME:-$HOME/.cache}/durable-streams/references"
mkdir -p "$refs"
printf 'References in %s\n' "$refs"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

checkout() {
  name=$1
  repository=$2
  revision=$3
  shift 3
  dest="$refs/$name"
  if [ ! -e "$dest" ]; then
    git clone --quiet --no-checkout --filter=blob:none "$repository" "$scratch/$name"
    git -C "$scratch/$name" sparse-checkout set "$@"
    git -C "$scratch/$name" checkout --quiet --detach "$revision"
    mv "$scratch/$name" "$dest"
  fi
  test "$(git -C "$dest" rev-parse HEAD)" = "$revision" || {
    echo "$dest already exists at a different revision" >&2
    exit 1
  }
  printf '%s %s\n' "$name" "$revision"
}

archive() {
  name=$1
  version=$2
  expected=$3
  folder="$name-$version"
  file="$scratch/$folder.crate"
  curl --fail --silent --show-error --location --retry 3 \
    "https://static.crates.io/crates/$name/$folder.crate" --output "$file"
  echo "$expected  $file" | shasum -a 256 --check
  tar xzf "$file" -C "$scratch"
  if [ ! -e "$refs/$folder" ]; then
    mv "$scratch/$folder" "$refs/$folder"
    return
  fi
  diff -qr "$scratch/$folder" "$refs/$folder"
}

checkout protocol https://github.com/durable-streams/durable-streams.git \
  461b40267aabd644558f9b19dbb9507dd5f691cf \
  packages/server packages/server-conformance-tests packages/client packages/state packages/caddy-plugin
suite=$(cd adapters/bun && node -p 'require.resolve("@durable-streams/server-conformance-tests/package.json")')
cmp "$refs/protocol/packages/server-conformance-tests/src/index.ts" "$(dirname "$suite")/src/index.ts"

archive durable-streams 0.1.5 472721e61ca191520c5e2b9bf8859aa8f9aa85599027f9103addbf695724b8ad
archive durable-streams-server 0.3.0 a1954c7df11d7c3f0d41818a0d833ec3b61df93f55745ddc1ef2666a6645766d
archive rivet-durable-streams 0.1.7 406305fe13d8c5126b895a82234ba356ec868e58553171c5a03b4c41d9912335
archive ursula-stream 0.12.5 81cf451dc356fafb99c0d53634e3071e83c5c8d602c6be221ef5e76296eb83f1

if [ "${1:-}" = "--ellie" ]; then
  checkout ellie https://github.com/ShaulLavo/ellie.git \
    3d11865f71a94281224d8c2dc7b32c303e2761b3 \
    packages/durable-streams packages/streams-client packages/streams-state packages/db
fi
