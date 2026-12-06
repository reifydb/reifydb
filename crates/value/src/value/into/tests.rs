// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::f64::consts::PI;

use crate::value::{
	Value, blob::Blob, into::IntoValue, ordered_f32::OrderedF32, ordered_f64::OrderedF64, value_type::ValueType,
};

#[test]
fn test_into_value_primitives() {
	assert_eq!(true.into_value(), Value::Bool(true));
	assert_eq!(false.into_value(), Value::Bool(false));

	assert_eq!(42i8.into_value(), Value::Int8(42));
	assert_eq!(1234i16.into_value(), Value::Int16(1234));
	assert_eq!(123456i32.into_value(), Value::Int32(123456));
	assert_eq!(1234567890i64.into_value(), Value::Int64(1234567890));
	assert_eq!(12345678901234567890i128.into_value(), Value::Int128(12345678901234567890));

	assert_eq!(42u8.into_value(), Value::Uint8(42));
	assert_eq!(1234u16.into_value(), Value::Uint16(1234));
	assert_eq!(123456u32.into_value(), Value::Uint32(123456));
	assert_eq!(1234567890u64.into_value(), Value::Uint64(1234567890));
	assert_eq!(12345678901234567890u128.into_value(), Value::Uint128(12345678901234567890));

	assert_eq!(3.14f32.into_value(), Value::Float32(OrderedF32::try_from(3.14f32).unwrap()));
	assert_eq!(PI.into_value(), Value::Float64(OrderedF64::try_from(PI).unwrap()));

	assert_eq!(
		f32::NAN.into_value(),
		Value::None {
			inner: ValueType::Float32
		}
	);
	assert_eq!(
		f64::NAN.into_value(),
		Value::None {
			inner: ValueType::Float64
		}
	);
}

#[test]
fn test_into_value_strings() {
	assert_eq!("hello".into_value(), Value::Utf8("hello".to_string()));
	assert_eq!("world".to_string().into_value(), Value::Utf8("world".to_string()));
}

#[test]
fn test_into_value_option() {
	assert_eq!(Some(42i32).into_value(), Value::Int32(42));
	assert_eq!(None::<i32>.into_value(), Value::none());
	assert_eq!(Some("hello").into_value(), Value::Utf8("hello".to_string()));
	assert_eq!(None::<&str>.into_value(), Value::none());
}

#[test]
fn test_into_value_bytes() {
	let vec_bytes = vec![1u8, 2, 3, 4];
	assert_eq!(vec_bytes.clone().into_value(), Value::Blob(Blob::new(vec![1, 2, 3, 4])));

	let slice_bytes: &[u8] = &[5, 6, 7, 8];
	assert_eq!(slice_bytes.into_value(), Value::Blob(Blob::from_slice(&[5, 6, 7, 8])));

	let array_bytes: [u8; 4] = [9, 10, 11, 12];
	assert_eq!(array_bytes.into_value(), Value::Blob(Blob::from_slice(&[9, 10, 11, 12])));

	let array_ref: &[u8; 3] = &[13, 14, 15];
	assert_eq!(array_ref.into_value(), Value::Blob(Blob::from_slice(&[13, 14, 15])));

	let vec = vec![16, 17, 18];
	assert_eq!(vec.into_value(), Value::Blob(Blob::new(vec![16, 17, 18])));
}
