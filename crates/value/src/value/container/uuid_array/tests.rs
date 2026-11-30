// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn uuid7_array_takes_the_vec_allocation_without_copying() {
	let mut values = Vec::with_capacity(8);
	for i in 1..=3u128 {
		values.push(Uuid7(Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0000 | i)));
	}
	assert!(values.capacity() > values.len());
	let expected = values.clone();
	let ptr = values.as_ptr().cast::<u8>();

	let array = uuid7_array(values);

	assert_eq!(array.value_data().as_ptr(), ptr);
	assert_eq!(array.len(), expected.len());
	assert_eq!(uuid7s(&array), expected.as_slice());
	for (i, value) in expected.iter().enumerate() {
		assert_eq!(array.value(i), value.as_bytes());
	}
}
