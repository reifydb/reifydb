// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_value::value::{
	Value, ordered_f32::OrderedF32, ordered_f64::OrderedF64, to_value::ToValue, value_type::ValueType,
};

use crate::{
	error::DecodeError,
	frame::decode::Cells,
	json::from::{
		cell_error, parse_blob, parse_date_text, parse_datetime_text, parse_decimal_text, parse_digest_text,
		parse_duration_text, parse_identity_id, parse_time_text, parse_uuid4_text, parse_uuid7_text,
	},
};

fn cells(
	name: &str,
	ty: &ValueType,
	rows: Vec<Option<String>>,
	parse: impl Fn(&str) -> Option<Value>,
) -> Result<Cells, DecodeError> {
	rows.into_iter()
		.enumerate()
		.map(|(row, cell)| match cell {
			None => Ok(None),
			Some(text) => parse(&text).map(Some).ok_or_else(|| cell_error(name, row, ty, &text)),
		})
		.collect()
}

struct Parsed<P> {
	parse: P,
}

impl<P, T> Parsed<P>
where
	P: Fn(&str) -> Option<T>,
	T: ToValue,
{
	fn new(parse: P) -> Self {
		Parsed {
			parse,
		}
	}

	fn value(&self, text: &str) -> Option<Value> {
		(self.parse)(text).map(|value| value.to_value())
	}
}

fn number<N>(text: &str) -> Option<N>
where
	N: FromStr,
{
	text.parse().ok()
}

pub(crate) fn base_column(
	name: &str,
	base: &ValueType,
	rows: Vec<Option<String>>,
) -> Result<(ValueType, Cells), DecodeError> {
	let cells = match base {
		ValueType::Bool => cells(name, base, rows, |s| s.parse().ok().map(Value::Bool))?,
		ValueType::Float32 => cells(name, base, rows, |text| {
			Parsed::new(|s: &str| s.parse().ok().map(OrderedF32::canonical)).value(text)
		})?,
		ValueType::Float64 => cells(name, base, rows, |text| {
			Parsed::new(|s: &str| s.parse().ok().map(OrderedF64::canonical)).value(text)
		})?,
		ValueType::Int8 => cells(name, base, rows, |text| Parsed::new(number::<i8>).value(text))?,
		ValueType::Int16 => cells(name, base, rows, |text| Parsed::new(number::<i16>).value(text))?,
		ValueType::Int32 => cells(name, base, rows, |text| Parsed::new(number::<i32>).value(text))?,
		ValueType::Int64 => cells(name, base, rows, |text| Parsed::new(number::<i64>).value(text))?,
		ValueType::Int128 => cells(name, base, rows, |text| Parsed::new(number::<i128>).value(text))?,
		ValueType::Uint8 => cells(name, base, rows, |text| Parsed::new(number::<u8>).value(text))?,
		ValueType::Uint16 => cells(name, base, rows, |text| Parsed::new(number::<u16>).value(text))?,
		ValueType::Uint32 => cells(name, base, rows, |text| Parsed::new(number::<u32>).value(text))?,
		ValueType::Uint64 => cells(name, base, rows, |text| Parsed::new(number::<u64>).value(text))?,
		ValueType::Uint128 => cells(name, base, rows, |text| Parsed::new(number::<u128>).value(text))?,
		ValueType::Date => cells(name, base, rows, |text| Parsed::new(parse_date_text).value(text))?,
		ValueType::DateTime => cells(name, base, rows, |text| Parsed::new(parse_datetime_text).value(text))?,
		ValueType::Time => cells(name, base, rows, |text| Parsed::new(parse_time_text).value(text))?,
		ValueType::Duration => cells(name, base, rows, |text| Parsed::new(parse_duration_text).value(text))?,
		ValueType::Uuid4 => cells(name, base, rows, |text| Parsed::new(parse_uuid4_text).value(text))?,
		ValueType::Uuid7 => cells(name, base, rows, |text| Parsed::new(parse_uuid7_text).value(text))?,
		ValueType::IdentityId => cells(name, base, rows, |text| Parsed::new(parse_identity_id).value(text))?,
		ValueType::Blob => cells(name, base, rows, |s| parse_blob(s).map(Value::Blob))?,
		ValueType::Decimal {
			precision,
			scale,
		} => cells(name, base, rows, |text| parse_decimal_text(text, *precision, *scale).map(Value::Decimal))?,
		ValueType::Digest {
			inner,
			accuracy,
		} => cells(name, base, rows, |text| {
			parse_digest_text(&inner.spec().value_type, *accuracy, text)
				.map(|digest| Value::Digest(Box::new(digest)))
		})?,
		ValueType::Utf8
		| ValueType::Any
		| ValueType::DictionaryId(_)
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_) => {
			return Ok((ValueType::Utf8, cells(name, base, rows, |s| Some(Value::Utf8(s.to_string())))?));
		}
		ValueType::Enum(_) => cells(name, base, rows, |s| Some(Value::Utf8(s.to_string())))?,
	};
	Ok((base.clone(), cells))
}
