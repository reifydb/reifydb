#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -u

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

pids=()
index=0
for command in "$@"; do
	bash -c "$command" > "$dir/$index.out" 2>&1 &
	pids+=($!)
	index=$((index + 1))
done

failed=0
index=0
for pid in "${pids[@]}"; do
	wait "$pid" || failed=1
	cat "$dir/$index.out"
	index=$((index + 1))
done

exit $failed
