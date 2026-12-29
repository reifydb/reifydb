// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::format::Encoding;
use reifydb_value::value::{Value, datetime::DateTime, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<DateTime>) -> ColumnData {
	data(ValueType::DateTime, v.into_iter().map(Value::DateTime))
}

crate::delta_tests! {
	ascending: {
		let base = 1_700_000_000_000_000_000i64;
		(0..200).map(|i| DateTime::from_nanos(base + i * 1_000_000_000)).collect::<Vec<_>>()
	},
	descending: {
		let base = 1_700_000_000_000_000_000i64;
		(0..200).rev().map(|i| DateTime::from_nanos(base + i * 1_000_000_000)).collect::<Vec<_>>()
	},
	unsorted: {
		let base = 1_700_000_000_000_000_000i64;
		(0..200).map(|i| DateTime::from_nanos(base + ((i * 7 + 13) % 200) * 1_000_000_000)).collect::<Vec<_>>()
	},
}

#[test]
fn ascending_across_the_i64_sign_boundary_wraps() {
	// nanos stepping up across 2^63 must wrap to a one byte delta, never overflow or fall back to plain
	crate::result_set::common::assert_forced_round_trip_beats_plain(
		"test",
		make(vec![DateTime::from_nanos(i64::MAX), DateTime::from_nanos(i64::MIN)]),
		Encoding::Delta,
	);
}

#[test]
fn descending_across_the_i64_sign_boundary_wraps() {
	// nanos stepping down across 2^63 must wrap to a one byte delta, never overflow or fall back to plain
	crate::result_set::common::assert_forced_round_trip_beats_plain(
		"test",
		make(vec![DateTime::from_nanos(i64::MIN), DateTime::from_nanos(i64::MAX)]),
		Encoding::Delta,
	);
}
