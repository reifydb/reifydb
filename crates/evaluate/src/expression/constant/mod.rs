// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod temporal;

use reifydb_core::expression::constant::ConstantExpression;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{
		Value,
		boolean::parse::parse_bool,
		constraint::{precision::Precision, scale::Scale},
		decimal::parse::parse_decimal,
		number::parse::{parse_primitive_int, parse_primitive_uint},
		temporal::parse::duration::parse_duration,
		value_type::{ValueType, field::FieldType},
	},
};
use temporal::TemporalParser;

pub(crate) fn constant_value(expr: &ConstantExpression) -> Result<(Value, FieldType), ValueError> {
	Ok(match expr {
		ConstantExpression::Bool {
			fragment,
		} => match parse_bool(fragment.clone()) {
			Ok(v) => typed(Value::Bool(v)),
			Err(err) => return_error!(err.diagnostic()),
		},
		ConstantExpression::Number {
			fragment,
		} => number_value(fragment)?,
		ConstantExpression::Text {
			fragment,
		} => typed(Value::Utf8(fragment.text().to_string())),
		ConstantExpression::Temporal {
			fragment,
		} => typed(TemporalParser::parse_temporal(fragment.clone())?),
		ConstantExpression::Duration {
			fragment,
		} => typed(Value::Duration(parse_duration(fragment.clone())?)),
		ConstantExpression::None {
			..
		} => (Value::none(), FieldType::optional_any()),
	})
}

fn typed(value: Value) -> (Value, FieldType) {
	let field_type = FieldType::from(value.get_type());
	(value, field_type)
}

fn number_value(fragment: &Fragment) -> Result<(Value, FieldType), ValueError> {
	let text = fragment.text();
	if text.contains(['.', 'e', 'E']) {
		return decimal_value(fragment);
	}
	if let Ok(v) = parse_primitive_int::<i8>(fragment.clone()) {
		return Ok(typed(Value::Int8(v)));
	}
	if let Ok(v) = parse_primitive_int::<i16>(fragment.clone()) {
		return Ok(typed(Value::Int16(v)));
	}
	if let Ok(v) = parse_primitive_int::<i32>(fragment.clone()) {
		return Ok(typed(Value::Int32(v)));
	}
	if let Ok(v) = parse_primitive_int::<i64>(fragment.clone()) {
		return Ok(typed(Value::Int64(v)));
	}
	if let Ok(v) = parse_primitive_int::<i128>(fragment.clone()) {
		return Ok(typed(Value::Int128(v)));
	}
	if let Ok(v) = parse_primitive_uint::<u128>(fragment.clone()) {
		return Ok(typed(Value::Uint128(v)));
	}
	decimal_value(fragment)
}

fn decimal_value(fragment: &Fragment) -> Result<(Value, FieldType), ValueError> {
	let value = parse_decimal(fragment.clone())?;
	let precision = Precision::new(value.digits().max(value.scale()));
	let scale = Scale::new(value.scale());
	Ok((Value::Decimal(value), FieldType::from(ValueType::decimal(precision, scale))))
}

#[cfg(test)]
mod tests;
