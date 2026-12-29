// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::format::Encoding;
use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<u64>) -> ColumnData {
	data(ValueType::Uint64, v.into_iter().map(Value::Uint64))
}

crate::delta_rle_tests! {
	constant_stride: (1..=500u64).map(|i| i * 1000).collect::<Vec<_>>(),
	descending_stride: (1..=500u64).rev().map(|i| i * 1000).collect::<Vec<_>>(),
}

#[test]
fn ascending_across_the_i64_sign_boundary_wraps() {
	// a u64 step up across 2^63 must wrap to a one byte delta run, never overflow or fall back to plain
	crate::result_set::common::assert_forced_round_trip_beats_plain(
		"test",
		make(vec![i64::MAX as u64, i64::MIN as u64]),
		Encoding::DeltaRle,
	);
}

#[test]
fn descending_across_the_i64_sign_boundary_wraps() {
	// a u64 step down across 2^63 must wrap to a one byte delta run, never overflow or fall back to plain
	crate::result_set::common::assert_forced_round_trip_beats_plain(
		"test",
		make(vec![i64::MIN as u64, i64::MAX as u64]),
		Encoding::DeltaRle,
	);
}
