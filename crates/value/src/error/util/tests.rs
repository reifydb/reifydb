// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod value_max {
	use crate::{error::util::value_max, value::value_type::ValueType};

	#[test]
	fn test_signed_ints() {
		assert_eq!(value_max(ValueType::Int8), "127");
		assert_eq!(value_max(ValueType::Int16), "32_767");
		assert_eq!(value_max(ValueType::Int32), "2_147_483_647");
		assert_eq!(value_max(ValueType::Int64), "9_223_372_036_854_775_807");
		assert_eq!(value_max(ValueType::Int128), "170_141_183_460_469_231_731_687_303_715_884_105_727");
	}

	#[test]
	fn test_unsigned_ints() {
		assert_eq!(value_max(ValueType::Uint8), "255");
		assert_eq!(value_max(ValueType::Uint16), "65_535");
		assert_eq!(value_max(ValueType::Uint32), "4_294_967_295");
		assert_eq!(value_max(ValueType::Uint64), "18_446_744_073_709_551_615");
		assert_eq!(value_max(ValueType::Uint128), "340_282_366_920_938_463_463_374_607_431_768_211_455");
	}

	#[test]
	fn test_floats() {
		assert_eq!(value_max(ValueType::Float32), "+3.4e38");
		assert_eq!(value_max(ValueType::Float64), "+1.8e308");
	}
}

mod value_range {
	use crate::{error::util::value_range, value::value_type::ValueType};

	#[test]
	fn test_signed_ints() {
		assert_eq!(value_range(ValueType::Int8), "-128 to 127");
		assert_eq!(value_range(ValueType::Int16), "-32_768 to 32_767");
		assert_eq!(value_range(ValueType::Int32), "-2_147_483_648 to 2_147_483_647");
		assert_eq!(value_range(ValueType::Int64), "-9_223_372_036_854_775_808 to 9_223_372_036_854_775_807");
		assert_eq!(
			value_range(ValueType::Int128),
			"-170_141_183_460_469_231_731_687_303_715_884_105_728 to 170_141_183_460_469_231_731_687_303_715_884_105_727"
		);
	}

	#[test]
	fn test_unsigned_ints() {
		assert_eq!(value_range(ValueType::Uint8), "0 to 255");
		assert_eq!(value_range(ValueType::Uint16), "0 to 65_535");
		assert_eq!(value_range(ValueType::Uint32), "0 to 4_294_967_295");
		assert_eq!(value_range(ValueType::Uint64), "0 to 18_446_744_073_709_551_615");
		assert_eq!(value_range(ValueType::Uint128), "0 to 340_282_366_920_938_463_463_374_607_431_768_211_455");
	}

	#[test]
	fn test_floats() {
		assert_eq!(value_range(ValueType::Float32), "-3.4e38 to +3.4e38");
		assert_eq!(value_range(ValueType::Float64), "-1.8e308 to +1.8e308");
	}
}

mod parameterized {
	use crate::{
		error::util::{value_max, value_range},
		value::{
			constraint::{precision::Precision, scale::Scale},
			value_type::ValueType,
		},
	};

	#[test]
	fn range_follows_the_declared_precision_and_scale() {
		let decimal = ValueType::decimal(Precision::new(10), Scale::new(2));
		assert_eq!(value_max(decimal.clone()), "99_999_999.99");
		assert_eq!(value_range(decimal), "-99_999_999.99 to 99_999_999.99");
		assert_eq!(value_max(ValueType::decimal(Precision::new(2), Scale::new(2))), "0.99");
	}
}
