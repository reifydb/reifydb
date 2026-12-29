#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB
set -e

# publish-release.sh - Publishes all packages to their respective registries
# Usage: ./publish-release.sh <version> [--dry-run]

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Check if version argument is provided
if [ $# -lt 1 ]; then
    echo -e "${RED}Error: Version argument required${NC}"
    echo "Usage: $0 <version> [--dry-run]"
    echo "Example: $0 1.2.3"
    exit 1
fi

VERSION=$1
DRY_RUN=0
SKIP_CRATES=0
SKIP_PNPM=0

# Parse additional arguments
for arg in "${@:2}"; do
    case $arg in
        --dry-run)
            DRY_RUN=1
            echo -e "${YELLOW}DRY RUN MODE - No packages will be published${NC}"
            ;;
        --skip-crates)
            SKIP_CRATES=1
            ;;
        --skip-pnpm)
            SKIP_PNPM=1
            ;;
    esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Track publishing status
PUBLISH_LOG="$ROOT_DIR/.publish-status-${VERSION}.log"
FAILED_PACKAGES=""

# Function to log publishing status
log_publish() {
    local package=$1
    local status=$2
    echo "$(date '+%Y-%m-%d %H:%M:%S') - $package - $status" >> "$PUBLISH_LOG"
}

# Function to check if package was already published
was_published() {
    local package=$1
    if [ -f "$PUBLISH_LOG" ]; then
        grep -q "$package - SUCCESS" "$PUBLISH_LOG" 2>/dev/null
    else
        return 1
    fi
}

# Function to run command (respects dry-run mode)
run_cmd() {
    local cmd="$@"
    if [ $DRY_RUN -eq 1 ]; then
        echo -e "${BLUE}  [DRY RUN] Would execute: $cmd${NC}"
    else
        echo -e "${BLUE}  Executing: $cmd${NC}"
        eval "$cmd"
    fi
}

# Function to restore cargo config (called on exit)
restore_cargo_config() {
    if [ -f "$ROOT_DIR/.cargo/config.toml.disabled" ]; then
        echo -e "${BLUE}Restoring .cargo/config.toml...${NC}"
        mv "$ROOT_DIR/.cargo/config.toml.disabled" "$ROOT_DIR/.cargo/config.toml"
        echo -e "${GREEN}✓ Cargo config restored${NC}"
    fi
    if [ -f "$ROOT_DIR/Cargo.lock.publish-bak" ]; then
        if ! cmp -s "$ROOT_DIR/Cargo.lock" "$ROOT_DIR/Cargo.lock.publish-bak"; then
            echo -e "${YELLOW}Cargo.lock changed during publish, restoring...${NC}"
        fi
        mv "$ROOT_DIR/Cargo.lock.publish-bak" "$ROOT_DIR/Cargo.lock"
    fi
}

# Set up cleanup trap to always restore config
trap restore_cargo_config EXIT

echo -e "${BLUE}Publishing ReifyDB version ${VERSION}${NC}"
echo ""

# Check if config file exists and source it
if [ -f "$ROOT_DIR/release.toml" ]; then
    echo -e "${GREEN}✓ Found release.toml configuration${NC}"
    # Parse basic settings from release.toml (simplified parsing)
    if grep -q "crates_io = false" "$ROOT_DIR/release.toml"; then
        SKIP_CRATES=1
        echo -e "${YELLOW}  Skipping crates.io publishing (disabled in config)${NC}"
    fi
    if grep -q "npm_registry = false" "$ROOT_DIR/release.toml"; then
        SKIP_PNPM=1
        echo -e "${YELLOW}  Skipping pnpm publishing (disabled in config)${NC}"
    fi
fi

# Phase 1: Publish Rust crates to crates.io
if [ $SKIP_CRATES -eq 0 ]; then
    echo -e "${YELLOW}[Phase 1/2] Publishing Rust crates to crates.io${NC}"

    # Check if cargo-workspaces is installed
    if ! cargo ws --version &> /dev/null; then
        echo -e "${RED}  Error: cargo-workspaces not installed${NC}"
        echo -e "${YELLOW}  Install with: cargo install cargo-workspaces${NC}"
        echo -e "${YELLOW}  Or temporarily use CARGO_NET_OFFLINE=false cargo install cargo-workspaces${NC}"
        exit 1
    fi

    cd "$ROOT_DIR"
    cp "$ROOT_DIR/Cargo.lock" "$ROOT_DIR/Cargo.lock.publish-bak"

    # Temporarily disable .cargo/config.toml to allow publishing to crates.io
    if [ -f "$ROOT_DIR/.cargo/config.toml" ]; then
        echo -e "${BLUE}  Temporarily disabling .cargo/config.toml for publishing...${NC}"
        mv "$ROOT_DIR/.cargo/config.toml" "$ROOT_DIR/.cargo/config.toml.disabled"
        echo -e "${GREEN}  ✓ Cargo config disabled${NC}"
    fi

    publish_stub() {
        local name=$1
        local description=$2
        local stub_dir
        stub_dir="$(mktemp -d)"
        mkdir -p "$stub_dir/src"
        : > "$stub_dir/src/lib.rs"
        cat > "$stub_dir/Cargo.toml" <<EOF
[package]
name = "$name"
version = "$VERSION"
edition = "2024"
license = "Apache-2.0"
repository = "https://github.com/reifydb/reifydb"
description = "$description"

[workspace]
EOF
        local stub_args="publish --manifest-path $stub_dir/Cargo.toml --no-verify"
        if [ $DRY_RUN -eq 1 ]; then
            stub_args="$stub_args --dry-run"
        fi
        if [ -n "${CRATES_TOKEN:-}" ]; then
            stub_args="$stub_args --token ${CRATES_TOKEN}"
        elif [ -n "${CARGO_REGISTRY_TOKEN:-}" ]; then
            stub_args="$stub_args --token ${CARGO_REGISTRY_TOKEN}"
        fi
        echo -e "${BLUE}  Publishing $name stub ${VERSION}...${NC}"
        local stub_out
        if ! stub_out="$(cargo $stub_args 2>&1)"; then
            if echo "$stub_out" | grep -q "already exists"; then
                echo -e "${YELLOW}  $name ${VERSION} already published${NC}"
            else
                echo "$stub_out"
                log_publish "crates:$name" "FAILED"
                exit 1
            fi
        fi
        log_publish "crates:$name" "SUCCESS"
        rm -rf "$stub_dir"
    }

    publish_stub "reifydb-workspace-hack" "workspace-hack package, managed by hakari"
    publish_stub "reifydb-deps" "Third-party dependencies of ReifyDB as one shared library for fast test rebuilds"

    # Show publishing order
    echo -e "${BLUE}  Publishing order (automatically calculated):${NC}"
    cargo workspaces list | sed 's/^/    /'
    echo ""

    # Build cargo-workspaces command
    # --publish-as-is uses current version from Cargo.toml
    # --allow-branch release restricts publishing to release branch only
    # Note: --registry crates-io removed as it causes issues with cargo-workspaces
    CARGO_WS_ARGS="publish --publish-as-is --allow-branch release --publish-interval 30 --no-verify"

    if [ $DRY_RUN -eq 1 ]; then
        CARGO_WS_ARGS="$CARGO_WS_ARGS --dry-run"
        echo -e "${BLUE}  Running cargo-workspaces in dry-run mode...${NC}"
    fi

    # Set token if available
    if [ -n "${CRATES_TOKEN:-}" ]; then
        CARGO_WS_ARGS="$CARGO_WS_ARGS --token ${CRATES_TOKEN}"
    elif [ -n "${CARGO_REGISTRY_TOKEN:-}" ]; then
        CARGO_WS_ARGS="$CARGO_WS_ARGS --token ${CARGO_REGISTRY_TOKEN}"
    fi

    # Publish all crates using cargo-workspaces with retry logic
    echo -e "${BLUE}  Publishing Rust crates...${NC}"

    MAX_RETRIES=10
    RETRY_COUNT=0
    SUCCESS=false

    while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
        if cargo workspaces $CARGO_WS_ARGS; then
            SUCCESS=true
            break
        else
            RETRY_COUNT=$((RETRY_COUNT + 1))
            if [ $RETRY_COUNT -lt $MAX_RETRIES ]; then
                # Exponential backoff: 1s, 2s, 4s, 8s, 10s (capped at 10s)
                WAIT_TIME=$((2 ** (RETRY_COUNT - 1)))
                if [ $WAIT_TIME -gt 10 ]; then
                    WAIT_TIME=10
                fi
                echo -e "${YELLOW}  Retry $RETRY_COUNT/$MAX_RETRIES after ${WAIT_TIME}s (transient error)...${NC}"
                sleep $WAIT_TIME
            fi
        fi
    done

    if [ "$SUCCESS" = true ]; then
        log_publish "crates:all" "SUCCESS"
        echo -e "${GREEN}  ✓ All Rust crates published successfully${NC}"
    else
        log_publish "crates:all" "FAILED"
        echo -e "${RED}  ✗ Failed to publish Rust crates after $MAX_RETRIES attempts${NC}"
        FAILED_PACKAGES="$FAILED_PACKAGES crates:workspace"
        # Continue to Phase 2 (PNPM) even if Rust publishing fails
    fi
else
    echo -e "${YELLOW}[Phase 1/2] Skipping Rust crates (--skip-crates)${NC}"
fi

# Phase 2: Publish TypeScript packages to pnpm
if [ $SKIP_PNPM -eq 0 ]; then
    echo ""
    echo -e "${YELLOW}[Phase 2/2] Publishing TypeScript packages to pnpm${NC}"

    # Verify npm auth is configured before attempting to publish
    if ! pnpm whoami &>/dev/null; then
        echo -e "${RED}  Error: Not authenticated to npm registry${NC}"
        echo -e "${YELLOW}  Run 'pnpm login' or configure an auth token in .npmrc before releasing${NC}"
        log_publish "pnpm:all" "FAILED"
        FAILED_PACKAGES="$FAILED_PACKAGES pnpm:auth"
    else
        echo -e "${GREEN}  ✓ npm authentication verified${NC}"

        # Publish all TS packages via the root publish:all script
        # Order: core → client → console → react → shell → wasm
        echo -e "${BLUE}  Building WebAssembly packages...${NC}"
        run_cmd "$SCRIPT_DIR/build-wasm.sh wasm-release"

        cd "$ROOT_DIR/pkg/typescript"

        echo -e "${BLUE}  Building all TypeScript packages...${NC}"
        run_cmd "pnpm run build"

        echo -e "${BLUE}  Publishing all TypeScript packages...${NC}"
        if run_cmd "pnpm -r publish --access public --no-git-checks"; then
            log_publish "pnpm:all" "SUCCESS"
            echo -e "${GREEN}  ✓ All TypeScript packages published successfully${NC}"
        else
            log_publish "pnpm:all" "FAILED"
            echo -e "${RED}  ✗ Failed to publish TypeScript packages${NC}"
            FAILED_PACKAGES="$FAILED_PACKAGES pnpm:all"
        fi

        cd "$ROOT_DIR"
    fi
else
    echo -e "${YELLOW}[Phase 2/2] Skipping pnpm packages (--skip-pnpm)${NC}"
fi

# Summary
echo ""
echo -e "${BLUE}=====================================${NC}"

if [ -n "$FAILED_PACKAGES" ]; then
    echo -e "${YELLOW}PUBLISHING COMPLETED WITH ERRORS${NC}"
    echo -e "${YELLOW}=====================================${NC}"
    echo ""
    echo -e "${YELLOW}The following packages failed to publish:${NC}"
    for pkg in $FAILED_PACKAGES; do
        echo -e "${RED}  ✗ $pkg${NC}"
    done
    echo ""
    echo -e "${YELLOW}You can retry publishing by running this script again.${NC}"
    echo -e "${YELLOW}Successfully published packages will be skipped.${NC}"
    echo -e "${YELLOW}Status log: $PUBLISH_LOG${NC}"
    exit 1
else
    if [ $DRY_RUN -eq 1 ]; then
        echo -e "${GREEN}DRY RUN COMPLETED SUCCESSFULLY${NC}"
        echo -e "${GREEN}=====================================${NC}"
        echo ""
        echo -e "${GREEN}All packages would be published successfully.${NC}"
        echo -e "${BLUE}Run without --dry-run to actually publish.${NC}"
    else
        echo -e "${GREEN}ALL PACKAGES PUBLISHED SUCCESSFULLY${NC}"
        echo -e "${GREEN}=====================================${NC}"
        echo ""
        echo -e "${GREEN}Version ${VERSION} has been published to:${NC}"
        if [ $SKIP_CRATES -eq 0 ]; then
            echo -e "${GREEN}  ✓ crates.io (Rust packages)${NC}"
        fi
        if [ $SKIP_PNPM -eq 0 ]; then
            echo -e "${GREEN}  ✓ pnpm registry (TypeScript packages)${NC}"
        fi

        # Clean up status log on success
        rm -f "$PUBLISH_LOG"
    fi
    exit 0
fi