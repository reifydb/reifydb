#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -e

REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
TARGET="$REPO_ROOT/crates/workspace-hack/src/lib.rs"

generate() {
    printf '// SPDX-License-Identifier: Apache-2.0\n// Copyright (c) 2026 ReifyDB\n\n#![cfg(reifydb_shared_deps)]\n\n'
    cargo metadata --offline --format-version 1 --filter-platform x86_64-unknown-linux-gnu \
        --manifest-path "$REPO_ROOT/Cargo.toml" \
        | jq -r '.resolve.nodes[]
            | select(.id | test("reifydb-workspace-hack"))
            | .deps[]
            | select(any(.dep_kinds[]; .kind == null))
            | "extern crate \(.name);"' \
        | LC_ALL=C sort
}

if [ "$1" = "--check" ]; then
    if ! generate | diff -q - "$TARGET" > /dev/null; then
        echo "❌ $TARGET is out of date. Run: ./scripts/generate-shared-deps.sh"
        exit 1
    fi
    echo "✅ Shared dependency list is up to date."
    exit 0
fi

generate > "$TARGET.new"
mv "$TARGET.new" "$TARGET"
