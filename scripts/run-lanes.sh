#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

set -u

make_command=${1:?usage: run-lanes.sh <make command>}

export SWEEP_SKIP=1

log=$(mktemp)
one=""
two=""

stop() {
	[ -n "$one" ] && kill -- -"$one" 2>/dev/null
	[ -n "$two" ] && kill -- -"$two" 2>/dev/null
	rm -f "$log"
}
trap stop EXIT
trap 'exit 130' INT TERM

print_lane_two() {
	echo ""
	echo "==> lane two output"
	cat "$log"
}

setsid $make_command --no-print-directory lane-one &
one=$!
setsid $make_command --no-print-directory lane-two > "$log" 2>&1 &
two=$!

wait -n -p first "$one" "$two"
status=$?

if [ "$first" = "$one" ]; then
	finished="lane one"
	other=$two
	other_name="lane two"
else
	finished="lane two"
	other=$one
	other_name="lane one"
fi

if [ $status -ne 0 ]; then
	kill -- -"$other" 2>/dev/null
	wait "$other" 2>/dev/null
	print_lane_two
	echo ""
	echo "==> FAILED: $finished (exit=$status), $other_name stopped"
	exit 1
fi

wait "$other"
status=$?
print_lane_two

if [ $status -ne 0 ]; then
	echo ""
	echo "==> FAILED: $other_name (exit=$status)"
	exit 1
fi

echo ""
echo "==> both lanes passed"
