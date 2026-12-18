// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_sdk::flow::operator::extern_c::wire::state::ExternCStateUsage;
use reifydb_value::value::{Value, value_type::ValueType};

use super::{output::check_row, sample_from_usage};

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

fn emitted_text(text: &str) -> (RowShape, Vec<u8>) {
	let shape = RowShape::new(RowFamily::Operator, vec![RowShapeField::of("name", ValueType::Utf8)]);
	let mut row = shape.allocate_operator();
	shape.set_values(&mut row, &[Value::Utf8(text.to_string())]).expect("test row value must encode");
	let bytes = row.freeze().as_slice().to_vec();
	assert!(
		check_row(&shape, &bytes).is_ok(),
		"an untouched emitted row must pass, otherwise the refusals below prove nothing"
	);
	(shape, bytes)
}

#[test]
fn a_guest_row_with_invalid_utf8_text_is_refused() {
	// Invalid utf8 bytes in a text cell must be refused at the host, never decoded into a Utf8 value.
	let (shape, mut bytes) = emitted_text("é");
	let at = bytes.windows(2).position(|pair| pair == [0xC3, 0xA9]).expect("the text bytes are in the row");
	bytes[at] = 0xFF;
	bytes[at + 1] = 0xFE;
	let err = check_row(&shape, &bytes).unwrap_err();
	assert!(err.to_string().contains("as invalid utf8"), "{err}");
}

#[test]
fn a_guest_text_length_that_splits_a_char_is_refused() {
	// A length ending inside a multi-byte char leaves invalid utf8, so the host must refuse the row.
	let (shape, mut bytes) = emitted_text("é");
	let at = shape.fields()[0].offset as usize;
	bytes[at + 4..at + 8].copy_from_slice(&1u32.to_le_bytes());
	let err = check_row(&shape, &bytes).unwrap_err();
	assert!(err.to_string().contains("as invalid utf8"), "{err}");
}
