#!/usr/bin/env bash
# Assert a component's authored specification and its built artifact agree about
# what the component needs.
#
# Usage: grant_parity_check.sh <wasm-tools> <wit-lib> <grant-parity> <artifact> <spec>
#
# The scrape is the shared one every other reader of an artifact's imports uses;
# the comparison is Rust, where the grant word to WIT interface mapping is
# single-sourced with the host's own linker gating. Neither half knows what the
# other knows: this script holds no grant vocabulary, and the binary shells out
# to no toolchain.
set -euo pipefail

if [ "$#" -ne 5 ]; then
    echo "usage: $0 <wasm-tools> <wit-lib> <grant-parity> <artifact> <spec>" >&2
    exit 2
fi
wasm_tools="$1"
wit_lib="$2"
grant_parity="$3"
artifact="$4"
spec="$5"

export WASM_TOOLS="$wasm_tools"
# shellcheck source=/dev/null
. "$wit_lib"

imports="$(mktemp)"
trap 'rm -f "$imports"' EXIT
wit_imports "$artifact" > "$imports"

if ! "$grant_parity" --spec "$spec" --imports "$imports"; then
    echo
    echo "The specification packaged with this component and the component's own imports"
    echo "state different needs. Both are authored: the specification is what a deployment"
    echo "grants against, and the imports are what the code actually reaches for."
    echo "--- $artifact imports ---"
    cat "$imports"
    exit 1
fi
