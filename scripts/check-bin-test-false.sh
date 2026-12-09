#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -e

REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || pwd)

echo "Checking for tests in programs built with test = false..."
echo ""

TEST_PATTERN='#\[(tokio::)?test(\]|\()|#\[cfg\(test\)\]'
MOD_PATTERN='^[[:space:]]*(pub(\([a-z]+\))?[[:space:]]+)?mod[[:space:]]+[a-z0-9_]+;'

manifests=$(find "$REPO_ROOT/crates" "$REPO_ROOT/pkg" "$REPO_ROOT/bin" -name "Cargo.toml" \
    -not -path "*/vendor/*" \
    -not -path "*/target/*" \
    -not -path "*/node_modules/*" 2>/dev/null || true)

violation_count=0
visited=""

walk() {
    local file="$1"
    local is_root="$2"
    local program="$3"

    if [ ! -f "$file" ]; then
        return
    fi
    case " $visited " in
        *" $file "*) return ;;
    esac
    visited="$visited $file"

    local hits
    hits=$(grep -nE "$TEST_PATTERN" "$file" 2>/dev/null || true)
    if [ -n "$hits" ]; then
        while IFS= read -r hit; do
            echo "❌ ${file#$REPO_ROOT/}:$(echo "$hit" | cut -d: -f1) (program \"$program\")"
            violation_count=$((violation_count + 1))
        done <<< "$hits"
    fi

    local dir base stem
    dir=$(dirname "$file")
    base=$(basename "$file")
    stem="${base%.rs}"
    if [ "$is_root" != "yes" ] && [ "$base" != "mod.rs" ]; then
        dir="$dir/$stem"
    fi

    local mods
    mods=$(grep -oE "$MOD_PATTERN" "$file" 2>/dev/null | sed -E 's/.*mod[[:space:]]+([a-z0-9_]+);/\1/' || true)
    for m in $mods; do
        walk "$dir/$m.rs" "no" "$program"
        walk "$dir/$m/mod.rs" "no" "$program"
    done
}

while IFS= read -r manifest; do
    [ -z "$manifest" ] && continue
    package_dir=$(dirname "$manifest")
    entries=$(awk '
        function flush() {
            if (in_bin && test_off) {
                if (path == "") path = "src/main.rs"
                print name "\t" path
            }
        }
        /^\[/ { flush(); in_bin = ($0 == "[[bin]]"); name = ""; path = ""; test_off = 0; next }
        in_bin && /^name[[:space:]]*=/ { gsub(/^[^"]*"|".*$/, ""); name = $0 }
        in_bin && /^path[[:space:]]*=/ { gsub(/^[^"]*"|".*$/, ""); path = $0 }
        in_bin && /^test[[:space:]]*=[[:space:]]*false/ { test_off = 1 }
        END { flush() }
    ' "$manifest")
    [ -z "$entries" ] && continue
    while IFS=$'\t' read -r name path; do
        visited=""
        walk "$package_dir/$path" "yes" "$name"
    done <<< "$entries"
done <<< "$manifests"

if [ "$violation_count" -gt 0 ]; then
    echo ""
    echo "Found $violation_count test marker(s) in programs whose [[bin]] entry sets test = false."
    echo "Those tests never run. Remove test = false from the entry, or move the tests."
    exit 1
fi

echo "✅ No tests in test = false programs found!"
