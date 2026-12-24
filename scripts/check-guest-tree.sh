#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -euo pipefail

REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
PACKAGE="reifydb-sdk"
TARGET="wasm32-unknown-unknown"
FORBIDDEN='^(reifydb-core|reifydb-runtime|reifydb-wal|reifydb-store-.+|reifydb-flow-async|wasm-bindgen|js-sys|getrandom)$'

echo "Checking that a guest build of $PACKAGE pulls no host crate..."
echo ""

cd "$REPO_ROOT"

if ! tree=$(cargo tree -e normal,no-proc-macro --target "$TARGET" -p "$PACKAGE" --prefix none "$@"); then
    echo "❌ cargo tree failed for $PACKAGE on $TARGET"
    exit 1
fi

crates=$(echo "$tree" | awk 'NF { print $1 }' | sort -u)

if ! echo "$crates" | grep -qx "$PACKAGE"; then
    echo "❌ cargo tree printed no tree for $PACKAGE on $TARGET"
    exit 1
fi

violations=$(echo "$tree" | awk -v forbidden="$FORBIDDEN" '$1 ~ forbidden { print $1 "@" substr($2, 2) }' | sort -u)

if [ -n "$violations" ]; then
    while IFS= read -r crate; do
        echo "❌ $crate is in the guest tree of $PACKAGE"
    done <<< "$violations"
    echo ""
    while IFS= read -r crate; do
        cargo tree -e normal,no-proc-macro --target "$TARGET" -p "$PACKAGE" -i "$crate" "$@"
        echo ""
    done <<< "$violations"
    echo "A guest links only crates that build without a host. Move the dependency behind the mount feature."
    exit 1
fi

echo "✅ $(echo "$crates" | wc -l) crates in the guest tree, none of them a host crate"
