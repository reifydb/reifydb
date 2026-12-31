#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -euo pipefail

[ $# -ge 1 ] || { echo "usage: run-exclusive.sh <command>..."; exit 1; }

mkdir -p target
exec 9> target/make-test.lock
until flock -w 1 9; do
	echo "waiting for another make test in this worktree"
done
"$@"
