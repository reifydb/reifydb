#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB
# Check for inline qualified paths (crate::, super::, reifydb_*::, std::, or
# vendored crate paths) that should be top-level `use` imports instead.
#
# This script checks ALL .rs files in /crates/ for inline qualifications.
# Useful for CI validation or manual checks.
#
# Exit code: 0 if no violations, 1 if violations found

set -eo pipefail

REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || pwd)

echo "Checking for inline qualified paths in /crates/, /pkg/, and /bin/..."
echo ""

# Build pattern from vendor/ directory crate names (strip version suffixes, normalize hyphens)
vendor_pattern=""
if [ -d "$REPO_ROOT/vendor" ]; then
    vendor_pattern=$(ls "$REPO_ROOT/vendor" \
        | sed 's/-[0-9][0-9]*\.[0-9].*//' \
        | sort -u \
        | tr '-' '_' \
        | tr '\n' '|' \
        | sed 's/|$//')
fi

# Find all .rs files in /crates/, /pkg/, and /bin/ (excluding specific paths)
crates_files=$(find "$REPO_ROOT/crates" "$REPO_ROOT/pkg" "$REPO_ROOT/bin" -name "*.rs" \
    -not -path "*/tests/*" \
    -not -path "*/test_utils/*" \
    -not -path "*/vendor/*" \
    -not -path "*/generated/*" 2>/dev/null || true)

if [ -z "$crates_files" ]; then
    echo "No Rust files found in /crates/, /pkg/, or /bin/"
    exit 0
fi

check_files() {
    local file result violation
    for file in "$@"; do
        result=$(awk -v vendor_pat="$vendor_pattern" '
    BEGIN {
        in_block_comment = 0
        in_use_block = 0
        use_brace_depth = 0
        in_macro_rules = 0
        macro_brace_depth = 0
        in_string_literal = 0
        if (vendor_pat != "") {
            external_regex = "(^|[^a-zA-Z0-9_$:])(std|" vendor_pat ")::[^<]"
        } else {
            external_regex = "(^|[^a-zA-Z0-9_$:])std::[^<]"
        }
    }

    {
        orig_line = $0
        lineno = NR

        raw = $0
        gsub(/\047"\047/, "XXX", raw)

        line = ""
        i = 1
        n = length(raw)

        if (in_block_comment) {
            close_at = index(raw, "*/")
            if (close_at == 0) { next }
            i = close_at + 2
            in_block_comment = 0
        }

        if (in_string_literal) {
            found_close = 0
            while (i <= n) {
                c = substr(raw, i, 1)
                if (c == "\\") { i += 2; continue }
                if (c == "\"") { i += 1; found_close = 1; break }
                i += 1
            }
            if (!found_close) { next }
            in_string_literal = 0
        }

        while (i <= n) {
            c2 = substr(raw, i, 2)
            if (c2 == "//") {
                break
            } else if (c2 == "/*") {
                close_rel = index(substr(raw, i + 2), "*/")
                if (close_rel == 0) {
                    in_block_comment = 1
                    break
                }
                i = i + close_rel + 3
                continue
            } else if (substr(raw, i, 1) == "\"") {
                i += 1
                found_close = 0
                while (i <= n) {
                    cc = substr(raw, i, 1)
                    if (cc == "\\") { i += 2; continue }
                    if (cc == "\"") { i += 1; found_close = 1; break }
                    i += 1
                }
                if (!found_close) { in_string_literal = 1; break }
                continue
            } else {
                line = line substr(raw, i, 1)
                i += 1
            }
        }

        if (match(line, /\/\//)) {
            line = substr(line, 1, RSTART - 1)
        }

        # Skip lines inside macro_rules! blocks (body lines need qualified paths for hygiene)
        if (in_macro_rules) {
            tmp = line
            while (match(tmp, /[{}]/)) {
                ch = substr(tmp, RSTART, 1)
                if (ch == "{") macro_brace_depth++
                else macro_brace_depth--
                tmp = substr(tmp, RSTART + 1)
            }
            if (macro_brace_depth <= 0) { in_macro_rules = 0; macro_brace_depth = 0 }
            next
        }

        # Skip continuation lines of a multi-line use block
        if (in_use_block) {
            tmp = line
            while (match(tmp, /[{}]/)) {
                ch = substr(tmp, RSTART, 1)
                if (ch == "{") use_brace_depth++
                else use_brace_depth--
                tmp = substr(tmp, RSTART + 1)
            }
            if (use_brace_depth <= 0) { in_use_block = 0; use_brace_depth = 0 }
            next
        }

        # Skip lines that are `use` statements (and track multi-line blocks)
        stripped = line
        gsub(/^[[:space:]]+/, "", stripped)
        if (match(stripped, /^(pub([[:space:]]+|\([^)]*\)[[:space:]]*)?)?use[[:space:]]+/)) {
            tmp = line
            while (match(tmp, /[{}]/)) {
                ch = substr(tmp, RSTART, 1)
                if (ch == "{") use_brace_depth++
                else use_brace_depth--
                tmp = substr(tmp, RSTART + 1)
            }
            if (use_brace_depth > 0) in_use_block = 1
            next
        }

        # Skip attribute lines
        if (match(stripped, /^#\[/)) {
            next
        }

        # Detect start of macro_rules! blocks and skip their bodies
        if (match(stripped, /^(macro_rules![[:space:]]*[a-zA-Z_][a-zA-Z0-9_]*|reifydb_assertions![[:space:]]*)/)) {
            in_macro_rules = 1
            macro_brace_depth = 0
            tmp = line
            while (match(tmp, /[{}]/)) {
                ch = substr(tmp, RSTART, 1)
                if (ch == "{") macro_brace_depth++
                else macro_brace_depth--
                tmp = substr(tmp, RSTART + 1)
            }
            if (macro_brace_depth <= 0) { in_macro_rules = 0; macro_brace_depth = 0 }
            next
        }

        # Skip type alias definitions (pub type X<T> = qualified::path<T>)
        if (match(stripped, /^(pub[[:space:]]+)?type[[:space:]]+/)) {
            next
        }

        # Remove $crate:: (macro hygiene) before checking
        gsub(/\$crate::/, "", line)

        # Remove pub(crate) before checking
        gsub(/pub\(crate\)/, "", line)

        # Remove pub(in ...) visibility annotations (cannot be replaced with use imports)
        gsub(/pub\(in [^)]*\)/, "", line)

        # Skip lines inside macro_rules! bodies (contain $ pattern variables)
        if (match(line, /\$[a-zA-Z_]/)) {
            next
        }

        # Check for remaining crate::, super::, reifydb_*::, std::, or vendored crate:: occurrences
        # Note: [^a-zA-Z0-9_$:] excludes ':' to avoid flagging nested path components (e.g. ::log:: in local paths)
        if (match(line, /(^|[^a-zA-Z0-9_$:])crate::/) ||
            match(line, /(^|[^a-zA-Z0-9_$:])super::/) ||
            match(line, /(^|[^a-zA-Z0-9_$:])reifydb[a-zA-Z0-9_]*::/) ||
            match(line, external_regex)) {
            gsub(/[[:space:]]+$/, "", orig_line)
            print lineno ":" orig_line
        }
    }
        ' "$file") || exit 255
        if [ -n "$result" ]; then
            while IFS= read -r violation; do
                printf '%s:%s\n' "$file" "$violation"
            done <<< "$result"
        fi
    done
}
export -f check_files
export vendor_pattern

results=$(printf '%s\n' "$crates_files" \
    | xargs -d '\n' -n 64 -P "$(nproc)" bash -c 'check_files "$@"' _ \
    | sort -t: -k1,1 -k2,2n)

violations_found=false
violation_count=0

while IFS= read -r entry; do
    [ -n "$entry" ] || continue
    file="${entry%%:*}"
    violation="${entry#*:}"
    line_num=$(echo "$violation" | cut -d: -f1)
    content=$(echo "$violation" | cut -d: -f2-)

    if [ "$violations_found" = false ]; then
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo "❌ Inline qualification violations detected!"
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo ""
        violations_found=true
    fi

    rel_path="${file#$REPO_ROOT/}"
    echo "  📄 $rel_path:$line_num"
    echo "     $content"
    echo ""
    violation_count=$((violation_count + 1))
done <<< "$results"

if [ "$violations_found" = true ]; then
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "Found $violation_count violation(s)"
    echo ""
    echo "Inline qualified paths (crate::, super::, reifydb_*::, std::, vendored crates) should be"
    echo "replaced with top-level 'use' imports."
    echo ""
    echo "Example:"
    echo "  ❌ let x = crate::ast::Foo::Bar;"
    echo "  ❌ let y = reifydb_core::Value::Int(1);"
    echo "  ❌ let m = std::collections::HashMap::new();"
    echo "  ✅ use crate::ast::Foo;"
    echo "  ✅ use reifydb_core::Value;"
    echo "  ✅ use std::collections::HashMap;"
    echo "     let x = Foo::Bar;"
    echo "     let y = Value::Int(1);"
    echo "     let m = HashMap::new();"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    exit 1
else
    echo "✅ No inline qualification violations found!"
    echo ""
    echo "All qualified paths use top-level imports."
    exit 0
fi
