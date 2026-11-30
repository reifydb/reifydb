// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sdk::flow::operator::extern_c::wire::state::ExternCStateUsage;

use super::sample_from_usage;

#[test]
fn host_sample_decode_keeps_the_row_number_cache_off_the_state_total() {
	let usage = ExternCStateUsage {
		state_entries: 3,
		state_bytes: 128,
		row_number_entries: 2,
		row_number_bytes: 64,
		dropped_inserts_past_seal: 0,
		dropped_updates_past_seal: 0,
		dropped_removes_past_seal: 0,
		dropped_rows_in_sealed_windows: 0,
		dropped_changes_past_immutable: 0,
		dropped_refused_session_rows: 0,
		dropped_removes_of_forgotten_distinct: 0,
		memory_present: 1,
		row_number_cache_present: 1,
		dropped_inserts_past_seal_present: 0,
		dropped_updates_past_seal_present: 0,
		dropped_removes_past_seal_present: 0,
		dropped_rows_in_sealed_windows_present: 0,
		dropped_changes_past_immutable_present: 0,
		dropped_refused_session_rows_present: 0,
		dropped_removes_of_forgotten_distinct_present: 0,
	};

	let sample = sample_from_usage(&usage);

	let memory = sample.memory.expect("a present state memory must ship");
	assert_eq!(memory.entries.as_u64(), 3);
	assert_eq!(memory.bytes.as_bytes(), 128);
	let rows = sample.row_number_cache.expect("a present row number cache must ship");
	assert_eq!(rows.entries.as_u64(), 2);
	assert_eq!(rows.bytes.as_bytes(), 64);
}
