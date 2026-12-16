#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -u

make_command=${1:?usage: run-lanes.sh <make command>}

export SWEEP_SKIP=1

logs=target/lanes
mkdir -p "$logs"
log_one=$logs/lane-one.log
log_two=$logs/lane-two.log
one=""
two=""

stop() {
	[ -n "$one" ] && kill -- -"$one" 2>/dev/null
	[ -n "$two" ] && kill -- -"$two" 2>/dev/null
}
trap stop EXIT
trap 'exit 130' INT TERM

print_lane_two() {
	echo ""
	echo "==> lane two output"
	cat "$log_two"
}

print_digest() {
	echo ""
	echo "==> failed target:"
	grep -E '\*\*\* \[' "$2" | head -n 3
	echo "==> error lines:"
	grep -E 'error(\[E[0-9]+\])?:|panicked at|test result: FAILED|^FAIL ' "$2" | tail -n 20
	echo "==> last 40 lines of $1:"
	tail -n 40 "$2"
}

print_logs() {
	echo "==> full logs: $log_one  $log_two"
}

setsid bash -o pipefail -c "$make_command --no-print-directory lane-one 2>&1 | tee $log_one" &
one=$!
setsid $make_command --no-print-directory lane-two > "$log_two" 2>&1 &
two=$!

wait -n -p first "$one" "$two"
status=$?

if [ "$first" = "$one" ]; then
	finished="lane one"
	finished_log=$log_one
	other=$two
	other_name="lane two"
else
	finished="lane two"
	finished_log=$log_two
	other=$one
	other_name="lane one"
fi

if [ $status -ne 0 ]; then
	kill -- -"$other" 2>/dev/null
	wait "$other" 2>/dev/null
	[ "$finished" = "lane two" ] && print_lane_two
	print_digest "$finished" "$finished_log"
	echo ""
	echo "==> FAILED: $finished (exit=$status), $other_name stopped"
	print_logs
	exit 1
fi

wait "$other"
status=$?
print_lane_two

if [ $status -ne 0 ]; then
	if [ "$other_name" = "lane one" ]; then
		print_digest "$other_name" "$log_one"
	else
		print_digest "$other_name" "$log_two"
	fi
	echo ""
	echo "==> FAILED: $other_name (exit=$status)"
	print_logs
	exit 1
fi

echo ""
echo "==> both lanes passed"
