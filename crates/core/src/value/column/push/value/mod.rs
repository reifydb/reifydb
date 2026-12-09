// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		container::{
			any_array::push_any,
			dictionary_array,
			digest_array::push_digest,
			temporal_array::{date_to_native, datetime_to_native, duration_to_native, time_to_native},
		},
	},
};

use crate::{
	internal_error,
	value::column::builder::{ColumnBuilder, TypedBuilder, array::append_fixed},
};

macro_rules! push_or_promote {
	(native $self:expr, $val:expr, $col_variant:ident) => {
		match &mut $self.inner {
			TypedBuilder::$col_variant(builder) => Ok(builder.append_value($val)),
			_ => Err(mismatch(stringify!($col_variant))),
		}
	};

	(temporal $self:expr, $val:expr, $col_variant:ident, $to_native:ident) => {
		match &mut $self.inner {
			TypedBuilder::$col_variant(builder) => Ok(builder.append_value($to_native($val))),
			_ => Err(mismatch(stringify!($col_variant))),
		}
	};

	(fixed $self:expr, $val:expr, $col_variant:ident) => {
		match &mut $self.inner {
			TypedBuilder::$col_variant(builder) => Ok(append_fixed(builder, $val.as_bytes())),
			_ => Err(mismatch(stringify!($col_variant))),
		}
	};

	(varlen $self:expr, $val:expr, $col_variant:ident) => {
		match &mut $self.inner {
			TypedBuilder::$col_variant {
				builder,
				..
			} => Ok(builder.append_value($val)),
			_ => Err(mismatch(stringify!($col_variant))),
		}
	};

	(decimal $self:expr, $val:expr, $col_variant:ident) => {
		match &mut $self.inner {
			TypedBuilder::$col_variant(builder) => Ok(builder.push(&$val)),
			_ => Err(mismatch(stringify!($col_variant))),
		}
	};
}

fn mismatch(value: &str) -> ValueError {
	internal_error!("a {} value does not fit the column it is pushed into", value)
}

impl ColumnBuilder {
	pub fn push_value(&mut self, value: Value) {
		if let Err(err) = self.try_push_value(value) {
			panic!("{err}");
		}
	}

	pub fn try_push_value(&mut self, value: Value) -> Result<(), ValueError> {
		if matches!(self.inner, TypedBuilder::None(_)) && !matches!(value, Value::None { .. }) {
			panic!("the untyped none column can not take a value of type {:?}", value.get_type());
		}
		match value {
			Value::Enum(_) => {
				unreachable!("enum columns are only made at the result edge or from one value")
			}
			Value::Bool(v) => match &mut self.inner {
				TypedBuilder::Bool(builder) => Ok(builder.append_value(v)),
				_ => Err(mismatch("Bool")),
			},
			Value::Float32(v) => push_or_promote!(native self, v.value(), Float32),
			Value::Float64(v) => push_or_promote!(native self, v.value(), Float64),
			Value::Int8(v) => push_or_promote!(native self, v, Int8),
			Value::Int16(v) => push_or_promote!(native self, v, Int16),
			Value::Int32(v) => push_or_promote!(native self, v, Int32),
			Value::Int64(v) => push_or_promote!(native self, v, Int64),
			Value::Int128(v) => push_or_promote!(native self, v, Int128),
			Value::Uint8(v) => push_or_promote!(native self, v, Uint8),
			Value::Uint16(v) => push_or_promote!(native self, v, Uint16),
			Value::Uint32(v) => push_or_promote!(native self, v, Uint32),
			Value::Uint64(v) => push_or_promote!(native self, v, Uint64),
			Value::Uint128(v) => push_or_promote!(native self, v, Uint128),
			Value::Utf8(v) => push_or_promote!(varlen self, v, Utf8),
			Value::Date(v) => push_or_promote!(temporal self, v, Date, date_to_native),
			Value::DateTime(v) => push_or_promote!(temporal self, v, DateTime, datetime_to_native),
			Value::Time(v) => push_or_promote!(temporal self, v, Time, time_to_native),
			Value::Duration(v) => push_or_promote!(temporal self, v, Duration, duration_to_native),
			Value::Uuid4(v) => push_or_promote!(fixed self, v, Uuid4),
			Value::Uuid7(v) => push_or_promote!(fixed self, v, Uuid7),
			Value::IdentityId(v) => push_or_promote!(fixed self, v, IdentityId),
			Value::DictionaryId(v) => match &mut self.inner {
				TypedBuilder::DictionaryId {
					builder,
					..
				} => Ok(append_fixed(builder, &dictionary_array::encode(v))),
				_ => Err(mismatch("DictionaryId")),
			},
			Value::Blob(v) => push_or_promote!(varlen self, v.as_bytes(), Blob),
			Value::Decimal(v) => push_or_promote!(decimal self, v, Decimal),
			Value::None {
				..
			} => Ok(self.push_none()),
			Value::Type(t) => self.try_push_value(Value::Any(Box::new(Value::Type(t)))),
			Value::List(v) => self.try_push_value(Value::Any(Box::new(Value::List(v)))),
			Value::Record(v) => self.try_push_value(Value::Any(Box::new(Value::Record(v)))),
			Value::Tuple(v) => self.try_push_value(Value::Any(Box::new(Value::Tuple(v)))),
			Value::Any(v) => match &mut self.inner {
				TypedBuilder::Any {
					builder,
					..
				} => Ok(push_any(builder, &v)),
				_ => unreachable!("Cannot push Any value to non-Any column"),
			},
			Value::Digest(digest) => match &mut self.inner {
				TypedBuilder::Digest {
					builder,
					inner,
					accuracy,
				} => {
					if digest.inner() != inner || digest.accuracy() != *accuracy {
						panic!(
							"cannot push a Digest({}, {}) into a Digest({inner}, {accuracy}) column",
							digest.inner(),
							digest.accuracy()
						);
					}
					push_digest(builder, &digest);
					Ok(())
				}
				_ => Err(mismatch("Digest")),
			},
		}
	}
}

#[cfg(test)]
#[allow(clippy::approx_constant)]
pub mod tests;
