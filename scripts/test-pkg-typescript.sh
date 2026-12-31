#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -euo pipefail

usage="usage: test-pkg-typescript.sh test|test:integration [pnpm filter]..."
script=${1:?$usage}
shift

cd "$(dirname "$0")/.."

if [ ! -d pkg/typescript ]; then
	echo "Skipping TypeScript tests, directory pkg/typescript not found"
	exit 0
fi

limit=(systemd-run --user --scope --quiet -p MemoryHigh=24G -p MemoryMax=32G -p MemorySwapMax=0)

if [ "$script" = test ]; then
	cd pkg/typescript
	exec "${limit[@]}" pnpm -r "$@" --if-present --stream test
fi
[ "$script" = test:integration ] || { echo "$usage"; exit 1; }

log=target/testcontainer-ts.log

./target/gate/testcontainer > "$log" 2>&1 &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT

until (echo > /dev/tcp/127.0.0.1/18090) 2>/dev/null; do
	if ! kill -0 "$server" 2>/dev/null; then
		echo "testcontainer exited before it was ready:"
		cat "$log"
		exit 1
	fi
	sleep 1
done

cd pkg/typescript
REIFYDB_TYPESCRIPT_BUILT=1 "${limit[@]}" pnpm -r "$@" --stream test:integration
