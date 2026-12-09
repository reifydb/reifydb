// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	to_value::ToValue,
	value_type::ValueType,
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

fn parsed<T: ToValue>(parse: impl Fn(&str) -> Option<T>) -> impl Fn(&str) -> Option<Value> {
	move |text| parse(text).map(|value| value.to_value())
}

pub(crate) fn base_column(
	name: &str,
	base: &ValueType,
	rows: Vec<Option<String>>,
) -> Result<(ValueType, Cells), DecodeError> {
	let cells = match base {
		ValueType::Option(inner) => return base_column(name, inner, rows),
		ValueType::Bool => cells(name, base, rows, |s| s.parse().ok().map(Value::Bool))?,
		ValueType::Float32 => cells(name, base, rows, parsed(|s| s.parse().ok().map(OrderedF32::canonical)))?,
		ValueType::Float64 => cells(name, base, rows, parsed(|s| s.parse().ok().map(OrderedF64::canonical)))?,
		ValueType::Int8 => cells(name, base, rows, parsed(|s| s.parse::<i8>().ok()))?,
		ValueType::Int16 => cells(name, base, rows, parsed(|s| s.parse::<i16>().ok()))?,
		ValueType::Int32 => cells(name, base, rows, parsed(|s| s.parse::<i32>().ok()))?,
		ValueType::Int64 => cells(name, base, rows, parsed(|s| s.parse::<i64>().ok()))?,
		ValueType::Int128 => cells(name, base, rows, parsed(|s| s.parse::<i128>().ok()))?,
		ValueType::Uint8 => cells(name, base, rows, parsed(|s| s.parse::<u8>().ok()))?,
		ValueType::Uint16 => cells(name, base, rows, parsed(|s| s.parse::<u16>().ok()))?,
		ValueType::Uint32 => cells(name, base, rows, parsed(|s| s.parse::<u32>().ok()))?,
		ValueType::Uint64 => cells(name, base, rows, parsed(|s| s.parse::<u64>().ok()))?,
		ValueType::Uint128 => cells(name, base, rows, parsed(|s| s.parse::<u128>().ok()))?,
		ValueType::Date => cells(name, base, rows, parsed(parse_date_text))?,
		ValueType::DateTime => cells(name, base, rows, parsed(parse_datetime_text))?,
		ValueType::Time => cells(name, base, rows, parsed(parse_time_text))?,
		ValueType::Duration => cells(name, base, rows, parsed(parse_duration_text))?,
		ValueType::Uuid4 => cells(name, base, rows, parsed(parse_uuid4_text))?,
		ValueType::Uuid7 => cells(name, base, rows, parsed(parse_uuid7_text))?,
		ValueType::IdentityId => cells(name, base, rows, parsed(parse_identity_id))?,
		ValueType::Blob => cells(name, base, rows, |s| parse_blob(s).map(Value::Blob))?,
		ValueType::Decimal {
			precision,
			scale,
		} => cells(name, base, rows, |text| parse_decimal_text(text, *precision, *scale).map(Value::Decimal))?,
		ValueType::Digest {
			inner,
			accuracy,
		} => cells(name, base, rows, |text| {
			parse_digest_text(inner, *accuracy, text).map(|digest| Value::Digest(Box::new(digest)))
		})?,
		ValueType::Utf8
		| ValueType::Any
		| ValueType::DictionaryId
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_) => {
			return Ok((ValueType::Utf8, cells(name, base, rows, |s| Some(Value::Utf8(s.to_string())))?));
		}
		ValueType::Enum(_) => cells(name, base, rows, |s| Some(Value::Utf8(s.to_string())))?,
	};
	Ok((base.clone(), cells))
}
