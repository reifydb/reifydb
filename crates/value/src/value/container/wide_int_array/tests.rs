// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

const INT128_EXTREMES: [i128; 5] = [i128::MIN, -1, 0, 1, i128::MAX];

const UINT128_BOUNDARIES: [u128; 6] = [0, u64::MAX as u128, 1 << 64, (1 << 127) - 1, 1 << 127, u128::MAX];

#[test]
fn int128_round_trips_the_i128_extremes() {
	let array = wide_array(INT128_EXTREMES);
	assert_eq!(array.value_length() as usize, 16);
	assert_eq!(wides::<i128>(&array), INT128_EXTREMES);
	for (i, value) in INT128_EXTREMES.iter().enumerate() {
		assert_eq!(wide_at::<i128>(&array, i), Some(*value));
		assert_eq!(get_value::<i128>(&array, i), Value::Int128(*value));
	}
}

#[test]
fn uint128_round_trips_every_width_boundary() {
	let array = wide_array(UINT128_BOUNDARIES);
	assert_eq!(wides::<u128>(&array), UINT128_BOUNDARIES);
	for (i, value) in UINT128_BOUNDARIES.iter().enumerate() {
		assert_eq!(wide_at::<u128>(&array, i), Some(*value));
		assert_eq!(get_value::<u128>(&array, i), Value::Uint128(*value));
	}
}

#[test]
fn u128_at_reads_u128_max_and_nothing_past_the_end() {
	let array = wide_array([u128::MAX]);
	assert_eq!(wide_at::<u128>(&array, 0), Some(u128::MAX));
	assert_eq!(as_string::<u128>(&array, 0), u128::MAX.to_string());
	assert_eq!(wide_at::<u128>(&array, 1), None);
	assert_eq!(get_value::<u128>(&array, 1), Value::none_of(ValueType::Uint128));
	assert_eq!(as_string::<u128>(&array, 1), "none");
	let array = wide_array([i128::MIN]);
	assert_eq!(as_string::<i128>(&array, 0), i128::MIN.to_string());
	assert_eq!(get_value::<i128>(&array, 1), Value::none_of(ValueType::Int128));
}

#[test]
fn row_bytes_sort_like_the_numbers() {
	let signed = wide_array(INT128_EXTREMES);
	for i in 1..INT128_EXTREMES.len() {
		assert!(
			signed.value(i - 1) < signed.value(i),
			"{} must sort below {}",
			INT128_EXTREMES[i - 1],
			INT128_EXTREMES[i]
		);
	}
	let unsigned = wide_array(UINT128_BOUNDARIES);
	for i in 1..UINT128_BOUNDARIES.len() {
		assert!(
			unsigned.value(i - 1) < unsigned.value(i),
			"{} must sort below {}",
			UINT128_BOUNDARIES[i - 1],
			UINT128_BOUNDARIES[i]
		);
	}
}
