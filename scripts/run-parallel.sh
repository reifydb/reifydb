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

commands=("$@")
failed=0
failed_indexes=()
index=0
for pid in "${pids[@]}"; do
	if ! wait "$pid"; then
		failed=1
		failed_indexes+=("$index")
	fi
	cat "$dir/$index.out"
	index=$((index + 1))
done

for index in "${failed_indexes[@]}"; do
	echo ""
	echo "==> FAILED: ${commands[$index]}"
	tail -n 40 "$dir/$index.out"
done

exit $failed
