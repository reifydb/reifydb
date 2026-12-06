// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	duration::Duration,
	identity::IdentityId,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::ValueType,
};

pub trait GetType {
	fn get_type() -> ValueType;
}

impl GetType for bool {
	fn get_type() -> ValueType {
		ValueType::Bool
	}
}

impl GetType for f32 {
	fn get_type() -> ValueType {
		ValueType::Float32
	}
}

impl GetType for f64 {
	fn get_type() -> ValueType {
		ValueType::Float64
	}
}

impl GetType for i8 {
	fn get_type() -> ValueType {
		ValueType::Int1
	}
}

impl GetType for i16 {
	fn get_type() -> ValueType {
		ValueType::Int16
	}
}

impl GetType for i32 {
	fn get_type() -> ValueType {
		ValueType::Int32
	}
}

impl GetType for i64 {
	fn get_type() -> ValueType {
		ValueType::Int64
	}
}

impl GetType for i128 {
	fn get_type() -> ValueType {
		ValueType::Int128
	}
}

impl GetType for String {
	fn get_type() -> ValueType {
		ValueType::Utf8
	}
}

impl GetType for u8 {
	fn get_type() -> ValueType {
		ValueType::Uint1
	}
}

impl GetType for u16 {
	fn get_type() -> ValueType {
		ValueType::Uint16
	}
}

impl GetType for u32 {
	fn get_type() -> ValueType {
		ValueType::Uint32
	}
}

impl GetType for u64 {
	fn get_type() -> ValueType {
		ValueType::Uint64
	}
}

impl GetType for u128 {
	fn get_type() -> ValueType {
		ValueType::Uint128
	}
}

impl GetType for Date {
	fn get_type() -> ValueType {
		ValueType::Date
	}
}

impl GetType for Time {
	fn get_type() -> ValueType {
		ValueType::Time
	}
}

impl GetType for DateTime {
	fn get_type() -> ValueType {
		ValueType::DateTime
	}
}

impl GetType for Duration {
	fn get_type() -> ValueType {
		ValueType::Duration
	}
}

impl GetType for Uuid4 {
	fn get_type() -> ValueType {
		ValueType::Uuid4
	}
}

impl GetType for IdentityId {
	fn get_type() -> ValueType {
		ValueType::IdentityId
	}
}

impl GetType for Uuid7 {
	fn get_type() -> ValueType {
		ValueType::Uuid7
	}
}

impl GetType for Decimal {
	fn get_type() -> ValueType {
		ValueType::DECIMAL
	}
}
