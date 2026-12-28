#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -u

[ $# -ge 1 ] || { echo "usage: check-leftover-test-databases.sh <command>..."; exit 1; }

dir=/dev/shm
[ -d "$dir" ] || exec "$@"

databases() {
	find "$dir" -maxdepth 1 -name 'reifydb_*_*' -printf '%f\n' 2>/dev/null | sed 's/\.db.*$//' | sort -u
}

before=$(databases)
"$@" || exit $?

left=()
while read -r name; do
	[ -n "$name" ] || continue
	pid=${name#reifydb_}
	pid=${pid%%_*}
	[ -d "/proc/$pid" ] && continue
	compgen -G "$dir/$name*" >/dev/null && left+=("$name")
done < <(comm -13 <(echo "$before") <(databases))

if [ ${#left[@]} -gt 0 ]; then
	echo "==> FAILED: ${#left[@]} test databases left in $dir, a test ended without dropping its database:"
	printf '  %s\n' "${left[@]:0:20}"
	exit 1
fi
