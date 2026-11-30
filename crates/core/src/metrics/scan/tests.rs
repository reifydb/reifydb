// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn since_reports_only_what_the_caller_bracketed() {
	record_stored_rows_read(100);
	record_dead_entries(90);
	let rows = StoredRowsRead::sample();
	let dead = DeadEntries::sample();
	record_stored_rows_read(7);
	record_dead_entries(3);

	assert_eq!(rows.since(), 7, "rows read before the bracket must not be attributed to it");
	assert_eq!(dead.since(), 3);
}

#[test]
fn a_bracket_with_no_scan_reports_nothing() {
	record_stored_rows_read(5);
	record_dead_entries(5);
	let rows = StoredRowsRead::sample();
	let dead = DeadEntries::sample();

	assert_eq!((rows.since(), dead.since()), (0, 0));
}
