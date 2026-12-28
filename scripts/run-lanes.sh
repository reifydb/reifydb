#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -u

usage="usage: run-lanes.sh <make command> <lane> <lane>..."
make_command=${1:?$usage}
shift
lanes=("$@")
[ ${#lanes[@]} -ge 2 ] || { echo "$usage"; exit 1; }

export SWEEP_SKIP=1

logs=target/lanes
mkdir -p "$logs"
declare -A lane_of=()

stop() {
	for pid in "${!lane_of[@]}"; do
		kill -- -"$pid" 2>/dev/null
	done
}
trap stop EXIT
trap 'exit 130' INT TERM

print_lane() {
	echo ""
	echo "==> $1 output"
	cat "$logs/$1.log"
}

print_digest() {
	echo ""
	echo "==> failed target:"
	grep -E '\*\*\* \[' "$2" | head -n 3
	failures=$(awk '/^failures:$/{p=1} p{print} /^test result: FAILED/{p=0}' "$2" | head -n 150)
	compile=$(grep -E -A 15 '^error(\[E[0-9]+\])?:' "$2" | head -n 150)
	panics=$(grep -E -A 20 'panicked at' "$2" | head -n 150)
	[ -n "$failures" ] && printf '==> test failures:\n%s\n' "$failures"
	[ -n "$compile" ] && printf '==> compile errors:\n%s\n' "$compile"
	[ -z "$failures" ] && [ -n "$panics" ] && printf '==> panics:\n%s\n' "$panics"
	if [ -z "$failures$compile$panics" ]; then
		echo "==> last 40 lines of $1:"
		tail -n 40 "$2"
	fi
}

print_logs() {
	echo "==> full logs: ${lanes[*]/%/.log} in $logs"
}

live=${lanes[0]}
setsid bash -o pipefail -c "$make_command --no-print-directory $live 2>&1 | tee $logs/$live.log" &
lane_of[$!]=$live
for lane in "${lanes[@]:1}"; do
	setsid $make_command --no-print-directory "$lane" > "$logs/$lane.log" 2>&1 &
	lane_of[$!]=$lane
done

while [ ${#lane_of[@]} -gt 0 ]; do
	wait -n -p done_pid "${!lane_of[@]}"
	status=$?
	lane=${lane_of[$done_pid]}
	unset "lane_of[$done_pid]"

	if [ $status -ne 0 ]; then
		stopped="${lane_of[*]}"
		stop
		wait "${!lane_of[@]}" 2>/dev/null
		[ "$lane" != "$live" ] && print_lane "$lane"
		print_digest "$lane" "$logs/$lane.log"
		echo ""
		echo "==> FAILED: $lane (exit=$status)${stopped:+, stopped: $stopped}"
		print_logs
		exit 1
	fi
done

for lane in "${lanes[@]:1}"; do
	print_lane "$lane"
done

echo ""
echo "==> all lanes passed: ${lanes[*]}"
