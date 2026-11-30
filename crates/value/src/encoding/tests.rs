// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn every_row_field_declares_the_value_type_its_own_bytes_fill() {
	fn agree<T: RowField>() {
		assert_eq!(
			T::VALUE_TYPE.size(),
			T::ENCODED_SIZE,
			"{:?} declares a {}-byte slot but its LeBytes form is {} bytes",
			T::VALUE_TYPE,
			T::VALUE_TYPE.size(),
			T::ENCODED_SIZE
		);
	}

	agree::<bool>();
	agree::<f32>();
	agree::<f64>();
	agree::<i8>();
	agree::<i16>();
	agree::<i32>();
	agree::<i64>();
	agree::<i128>();
	agree::<u8>();
	agree::<u16>();
	agree::<u32>();
	agree::<u64>();
	agree::<u128>();
	agree::<Date>();
	agree::<DateTime>();
	agree::<Time>();
	agree::<Duration>();
	agree::<Uuid4>();
	agree::<Uuid7>();
	agree::<IdentityId>();
}

#[test]
fn every_width_is_the_size_of_its_own_byte_array() {
	assert_eq!(<u8 as LeBytes>::ENCODED_SIZE, 1);
	assert_eq!(<bool as LeBytes>::ENCODED_SIZE, 1);
	assert_eq!(<Date as LeBytes>::ENCODED_SIZE, 4);
	assert_eq!(<f32 as LeBytes>::ENCODED_SIZE, 4);
	assert_eq!(<DateTime as LeBytes>::ENCODED_SIZE, 8);
	assert_eq!(<Time as LeBytes>::ENCODED_SIZE, 8);
	assert_eq!(<RowNumber as LeBytes>::ENCODED_SIZE, 8);
	assert_eq!(<Duration as LeBytes>::ENCODED_SIZE, 16);
	assert_eq!(<Partition as LeBytes>::ENCODED_SIZE, 16);
	assert_eq!(<Uuid4 as LeBytes>::ENCODED_SIZE, 16);
	assert_eq!(<Uuid7 as LeBytes>::ENCODED_SIZE, 16);
	assert_eq!(<IdentityId as LeBytes>::ENCODED_SIZE, 16);
}

#[test]
fn byte_order_is_little_endian_regardless_of_host() {
	assert_eq!(0x0102_0304_0506_0708u64.to_le_bytes(), [8, 7, 6, 5, 4, 3, 2, 1]);
	assert_eq!(LeBytes::to_le_bytes(&DateTime::from_nanos(0x0102_0304_0506_0708)), [8, 7, 6, 5, 4, 3, 2, 1]);
	assert_eq!(LeBytes::to_le_bytes(&RowNumber(0x0102_0304_0506_0708)), [8, 7, 6, 5, 4, 3, 2, 1]);
	assert_eq!(LeBytes::to_le_bytes(&0x0102_0304i32), [4, 3, 2, 1]);
}

#[test]
fn every_implementor_round_trips_through_its_bytes() {
	assert!(bool::from_le_bytes(LeBytes::to_le_bytes(&true)));
	assert!(!bool::from_le_bytes(LeBytes::to_le_bytes(&false)));

	let dt = DateTime::from_nanos(1_700_000_123_456_789);
	assert_eq!(DateTime::from_le_bytes(LeBytes::to_le_bytes(&dt)), dt);

	let duration = Duration::new(13, 7, 1_234_567_890).unwrap();
	assert_eq!(Duration::from_le_bytes(LeBytes::to_le_bytes(&duration)), duration);

	let date = Date::from_days_since_epoch(19_000).unwrap();
	assert_eq!(Date::from_le_bytes(LeBytes::to_le_bytes(&date)), date);

	let time = Time::from_nanos_since_midnight(86_399_999_999_999).unwrap();
	assert_eq!(Time::from_le_bytes(LeBytes::to_le_bytes(&time)), time);

	let partition = Partition(0xdead_beef_cafe_babe_0123_4567_89ab_cdef);
	assert_eq!(Partition::from_le_bytes(LeBytes::to_le_bytes(&partition)), partition);
}

#[test]
fn the_slice_helpers_agree_with_the_array_form() {
	let mut buf = [0u8; 32];
	let dt = DateTime::from_nanos(1_700_000_123_456_789);

	dt.write_le(&mut buf[8..]);
	assert_eq!(&buf[8..16], LeBytes::to_le_bytes(&dt).as_ref());
	assert_eq!(DateTime::read_le(&buf[8..]), dt);
	assert!(buf[0..8].iter().all(|b| *b == 0), "write_le must not reach before its slot");
	assert!(buf[16..].iter().all(|b| *b == 0), "write_le must not reach past its slot");
}
