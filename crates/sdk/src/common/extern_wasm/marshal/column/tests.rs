// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_codec::tag::ValueKind;
use reifydb_core::value::{
	batch::batch,
	column::{
		builder::ColumnBuilder,
		factory,
		factory::{blob, bool, date, datetime, duration, time, uint128, utf8},
		nulls::with_nulls,
	},
};
use reifydb_value::value::{
	blob::Blob, column_view::ColumnView, date::Date, datetime::DateTime, diff_type::DiffType, duration::Duration,
	time::Time,
};

use crate::{
	common::extern_c::wire::columns::ExternCColumns,
	flow::{
		extern_c::wire::change::{ExternCChange, ExternCDiff},
		operator::{
			change::{BorrowedChange, BorrowedColumn},
			extern_c::binding::arena::Arena,
		},
	},
};

fn read_back<T>(data: (FieldRef, ArrayRef), read: impl Fn(&BorrowedColumn, usize) -> Option<T>) -> Vec<T> {
	let columns = batch(vec![data]).unwrap();
	let mut arena = Arena::new();
	let diff = ExternCDiff {
		diff_type: DiffType::Insert,
		pre: ExternCColumns::empty(),
		post: arena.marshal_columns(&columns).unwrap(),
	};
	let change = ExternCChange {
		diff_count: 1,
		diffs: &diff,
		..ExternCChange::empty()
	};
	// SAFETY: `change` points at `diff`, whose columns point into `arena` and `columns`; all outlive every read
	// below.
	let borrowed = unsafe { BorrowedChange::from_raw(&change) };
	let column =
		borrowed.diffs().next().expect("one diff").post().columns().next().expect("one column was marshalled");
	(0..columns.num_rows()).map(|row| read(&column, row).expect("every marshalled row must read back")).collect()
}

fn marshalled_parts(data: (FieldRef, ArrayRef)) -> (Vec<u8>, Vec<u64>, usize) {
	let columns = batch(vec![data]).unwrap();
	let mut arena = Arena::new();
	let diff = ExternCDiff {
		diff_type: DiffType::Insert,
		pre: ExternCColumns::empty(),
		post: arena.marshal_columns(&columns).unwrap(),
	};
	let change = ExternCChange {
		diff_count: 1,
		diffs: &diff,
		..ExternCChange::empty()
	};
	// SAFETY: `change` points at `diff`, whose columns point into `arena` and `columns`; all outlive every read
	// below.
	let borrowed = unsafe { BorrowedChange::from_raw(&change) };
	let column =
		borrowed.diffs().next().expect("one diff").post().columns().next().expect("one column was marshalled");
	(column.data_bytes().to_vec(), column.offsets().to_vec(), column.row_count())
}

fn frozen(column: (FieldRef, ArrayRef)) -> (FieldRef, ArrayRef) {
	let view = ColumnView::try_from(&column).unwrap();
	ColumnBuilder::from_view(&view).finish("c")
}

fn slice(column: (FieldRef, ArrayRef), start: usize, end: usize) -> (FieldRef, ArrayRef) {
	let (field, array) = column;
	(field, array.slice(start, end - start))
}

#[test]
fn frozen_utf8_slice_hands_guest_compact_parts() {
	let parent = frozen(utf8("c", ["aa", "bb", "cc", "dd"]));
	let (data, offsets, rows) = marshalled_parts(slice(parent, 1, 3));
	assert_eq!(rows, 2);
	assert_eq!(data, b"bbcc");
	assert_eq!(offsets, vec![0u64, 2, 4]);
}

#[test]
fn frozen_utf8_slice_reads_back_the_sliced_rows() {
	let parent = frozen(utf8("c", ["aa", "bb", "cc", "dd"]));
	let got = read_back(slice(parent, 2, 4), |column, row| {
		assert!(column.type_code() == ValueKind::Utf8 && column.defined_at(row).unwrap());
		column.str_at(row).unwrap().map(str::to_string)
	});
	assert_eq!(got, vec!["cc".to_string(), "dd".to_string()]);
}

#[test]
fn unsliced_utf8_column_bytes_match_container_layout() {
	let (data, offsets, rows) = marshalled_parts(utf8("c", ["a", "bc", "def"]));
	assert_eq!(rows, 3);
	assert_eq!(data, b"abcdef");
	assert_eq!(offsets, vec![0u64, 1, 3, 6]);
}

#[test]
fn frozen_blob_slice_hands_guest_compact_parts() {
	let parent = frozen(blob("c", [Blob::new(vec![1, 2]), Blob::new(vec![3]), Blob::new(vec![4, 5, 6])]));
	let (data, offsets, rows) = marshalled_parts(slice(parent, 1, 3));
	assert_eq!(rows, 2);
	assert_eq!(data, vec![3u8, 4, 5, 6]);
	assert_eq!(offsets, vec![0u64, 1, 4]);
}

#[test]
fn taken_bool_column_hands_guest_clean_tail_bits() {
	let (data, offsets, rows) = marshalled_parts(slice(bool("c", [true; 8]), 0, 3));
	assert_eq!(rows, 3);
	assert_eq!(data, vec![0b0000_0111u8]);
	assert!(offsets.is_empty());
}

#[test]
fn sliced_bool_column_starts_at_bit_zero() {
	let (data, _, rows) = marshalled_parts(slice(bool("c", [false, true, true, false, true]), 1, 4));
	assert_eq!(rows, 3);
	assert_eq!(data, vec![0b0000_0011u8]);
}

#[test]
fn uint128_rows_reach_the_guest_16_aligned() {
	let values = [1u128 << 64, u128::MAX, 0, (1u128 << 64) - 1];
	let inputs = [
		uint128("c", values),
		masked(factory::uint128("c", values.iter().copied().chain([0])), vec![true, true, true, true, false]),
	];
	for padding in [0usize, 8, 16, 24] {
		for input in inputs.clone() {
			let columns = batch(vec![input]).unwrap();
			let mut arena = Arena::new();
			arena.alloc(padding);
			let diff = ExternCDiff {
				diff_type: DiffType::Insert,
				pre: ExternCColumns::empty(),
				post: arena.marshal_columns(&columns).unwrap(),
			};
			let change = ExternCChange {
				diff_count: 1,
				diffs: &diff,
				..ExternCChange::empty()
			};
			// SAFETY: `change` points at `diff`, whose columns point into `arena` and `columns`; all
			// outlive every read below.
			let borrowed = unsafe { BorrowedChange::from_raw(&change) };
			let column = borrowed
				.diffs()
				.next()
				.expect("one diff")
				.post()
				.columns()
				.next()
				.expect("one column was marshalled");
			let data = column.data_bytes();
			assert_eq!(data.as_ptr() as usize % 16, 0, "padding {padding}: rows handed over 8-aligned");
			assert_eq!(
				data.len(),
				column.row_count() * 16,
				"padding {padding}: u128 rows must stay 16 bytes"
			);
			for (row, value) in values.iter().enumerate() {
				assert_eq!(data[row * 16..(row + 1) * 16], value.to_le_bytes(), "padding {padding}");
				assert!(
					column.type_code() == ValueKind::Uint128 && column.defined_at(row).unwrap(),
					"padding {padding}"
				);
				// SAFETY: asserted above: 16-aligned rows, `row_count` u128 cells long.
				let cell =
					unsafe { column.as_slice::<u128>() }.and_then(|cells| cells.get(row).copied());
				assert_eq!(cell, Some(*value), "padding {padding}");
			}
		}
	}
}

#[test]
fn datetime_column_marshal_borrow_roundtrip() {
	let values = vec![
		DateTime::from_nanos(0),
		DateTime::from_nanos(1_700_000_000_000_000_000),
		DateTime::from_nanos(i64::MAX),
	];
	let got = read_back(datetime("c", values.clone()), |column, row| {
		assert!(column.type_code() == ValueKind::DateTime && column.defined_at(row).unwrap());
		// SAFETY: DateTime cells marshal as aligned raw i64, and `DateTime` is transparent over i64.
		unsafe { column.as_slice::<DateTime>() }?.get(row).copied()
	});
	assert_eq!(got, values);
}

#[test]
fn date_column_marshal_borrow_roundtrip() {
	let values = vec![Date::default(), Date::new(2024, 3, 15).unwrap(), Date::new(1970, 1, 1).unwrap()];
	let got = read_back(date("c", values.clone()), |column, row| {
		assert!(column.type_code() == ValueKind::Date && column.defined_at(row).unwrap());
		// SAFETY: Date cells marshal as aligned raw i32, and `Date` is transparent over i32.
		unsafe { column.as_slice::<Date>() }?.get(row).copied()
	});
	assert_eq!(got, values);
}

#[test]
fn time_column_marshal_borrow_roundtrip() {
	let values = vec![
		Time::default(),
		Time::new(14, 30, 45, 123_456_789).unwrap(),
		Time::new(23, 59, 59, 999_999_999).unwrap(),
	];
	let got = read_back(time("c", values.clone()), |column, row| {
		assert!(column.type_code() == ValueKind::Time && column.defined_at(row).unwrap());
		// SAFETY: Time cells marshal as aligned raw u64, and `Time` is transparent over u64.
		unsafe { column.as_slice::<Time>() }?.get(row).copied()
	});
	assert_eq!(got, values);
}

#[test]
fn duration_column_marshal_borrow_roundtrip() {
	let values = vec![
		Duration::default(),
		Duration::new(13, 5, 3_600_000_000_000).expect("duration"),
		Duration::from_seconds(-30).expect("duration"),
	];
	let got = read_back(duration("c", values.clone()), |column, row| {
		assert!(column.type_code() == ValueKind::Duration && column.defined_at(row).unwrap());
		// SAFETY: Duration cells marshal aligned and `repr(C)`, so every bit pattern is valid.
		unsafe { column.as_slice::<Duration>() }?.get(row).copied()
	});
	assert_eq!(got, values);
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
