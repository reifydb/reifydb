// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		blob::Blob,
		decimal::parse::parse_decimal,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		temporal::parse::{
			date::parse_date, datetime::parse_datetime, duration::parse_duration, time::parse_time,
		},
		uuid::parse::{parse_identity_id, parse_uuid4, parse_uuid7},
		value_type::ValueType,
	},
};

use crate::{
	document::value::Value as GraphqlValue,
	schema::types::Scalar,
	values::{
		InputValue,
		given::{Given, GivenNode},
	},
};

const DIGITS_LIMIT: i64 = 1_000;

pub(crate) fn scalar_of(ty: &ValueType) -> Option<Scalar> {
	match ty {
		ValueType::Bool => Some(Scalar::Boolean),
		ValueType::Int8 | ValueType::Int16 | ValueType::Int32 | ValueType::Uint8 | ValueType::Uint16 => {
			Some(Scalar::Int)
		}
		ValueType::Int64 | ValueType::Int128 | ValueType::Uint32 | ValueType::Uint64 | ValueType::Uint128 => {
			Some(Scalar::BigInt)
		}
		ValueType::Float32 | ValueType::Float64 => Some(Scalar::Float),
		ValueType::Decimal {
			..
		} => Some(Scalar::BigDecimal),
		ValueType::Utf8 | ValueType::DictionaryId(_) => Some(Scalar::String),
		ValueType::Blob => Some(Scalar::Bytes),
		ValueType::Date => Some(Scalar::Date),
		ValueType::Time => Some(Scalar::Time),
		ValueType::DateTime => Some(Scalar::DateTime),
		ValueType::Duration => Some(Scalar::Duration),
		ValueType::Uuid4 | ValueType::Uuid7 | ValueType::IdentityId => Some(Scalar::Uuid),
		_ => None,
	}
}

pub(crate) fn accepts_literal(scalar: &Scalar, value: &GraphqlValue) -> bool {
	let value = match value {
		GraphqlValue::Number(number) => match scalar {
			Scalar::Int | Scalar::Id | Scalar::BigInt if !is_whole(number) => return false,
			_ => InputValue::Number(number.clone()),
		},
		GraphqlValue::String(text) => InputValue::String(text.clone()),
		GraphqlValue::Boolean(boolean) => InputValue::Boolean(*boolean),
		_ => {
			return matches!(scalar, Scalar::Custom { .. });
		}
	};
	coerce_scalar(scalar, &value).is_some()
}

pub(crate) fn coerce_scalar(scalar: &Scalar, value: &InputValue) -> Option<InputValue> {
	let accepted = match (scalar, value) {
		(
			Scalar::Custom {
				..
			},
			_,
		) => true,
		(Scalar::Int, InputValue::Number(number)) => {
			let number = whole_number(number)?;
			return number.parse::<i32>().is_ok().then_some(InputValue::Number(number));
		}
		(Scalar::BigInt, InputValue::Number(number)) => {
			let number = whole_number(number)?;
			return fits_big_int(&number).then_some(InputValue::Number(number));
		}
		(Scalar::Id, InputValue::Number(number)) => return whole_number(number).map(InputValue::String),
		(Scalar::BigInt, InputValue::String(text)) => is_whole(text) && fits_big_int(text),
		(Scalar::Float, InputValue::Number(number)) => {
			let float = number.parse::<f64>().ok().filter(|float| float.is_finite())?;
			return Some(InputValue::Number(format!("{float:?}")));
		}
		(Scalar::String | Scalar::Id, InputValue::String(_)) => true,
		(Scalar::Boolean, InputValue::Boolean(_)) => true,
		(Scalar::BigDecimal, InputValue::Number(text) | InputValue::String(text)) => {
			parse_decimal(Fragment::internal(text)).is_ok()
		}
		(Scalar::Bytes, InputValue::String(text)) => bytes(text).is_some(),
		(Scalar::Date, InputValue::String(text)) => parse_date(Fragment::internal(text)).is_ok(),
		(Scalar::Time, InputValue::String(text)) => parse_time(Fragment::internal(text)).is_ok(),
		(Scalar::DateTime, InputValue::String(text)) => parse_datetime(Fragment::internal(text)).is_ok(),
		(Scalar::Duration, InputValue::String(text)) => parse_duration(Fragment::internal(text)).is_ok(),
		(Scalar::Uuid, InputValue::String(text)) => {
			parse_uuid4(Fragment::internal(text)).is_ok() || parse_uuid7(Fragment::internal(text)).is_ok()
		}
		_ => false,
	};
	accepted.then(|| value.clone())
}

pub(crate) fn column_value(ty: &ValueType, value: &Given<'_>) -> Option<Value> {
	let text = match value.node {
		GivenNode::Written(GraphqlValue::Boolean(boolean))
		| GivenNode::Passed(InputValue::Boolean(boolean)) => {
			return (*ty == ValueType::Bool).then_some(Value::Bool(*boolean));
		}
		GivenNode::Written(GraphqlValue::Number(text) | GraphqlValue::String(text))
		| GivenNode::Passed(InputValue::Number(text) | InputValue::String(text)) => text,
		_ => return None,
	};
	let fragment = || Fragment::internal(text);
	match ty {
		ValueType::Int8 => text.parse().ok().map(Value::Int8),
		ValueType::Int16 => text.parse().ok().map(Value::Int16),
		ValueType::Int32 => text.parse().ok().map(Value::Int32),
		ValueType::Int64 => text.parse().ok().map(Value::Int64),
		ValueType::Int128 => text.parse().ok().map(Value::Int128),
		ValueType::Uint8 => text.parse().ok().map(Value::Uint8),
		ValueType::Uint16 => text.parse().ok().map(Value::Uint16),
		ValueType::Uint32 => text.parse().ok().map(Value::Uint32),
		ValueType::Uint64 => text.parse().ok().map(Value::Uint64),
		ValueType::Uint128 => text.parse().ok().map(Value::Uint128),
		ValueType::Float32 => {
			let float = text.parse::<f32>().ok().filter(|float| float.is_finite())?;
			OrderedF32::try_from(float).ok().map(Value::Float32)
		}
		ValueType::Float64 => {
			let float = text.parse::<f64>().ok().filter(|float| float.is_finite())?;
			OrderedF64::try_from(float).ok().map(Value::Float64)
		}
		ValueType::Decimal {
			..
		} => parse_decimal(fragment()).ok().map(Value::Decimal),
		ValueType::Utf8 | ValueType::DictionaryId(_) => Some(Value::Utf8(text.clone())),
		ValueType::Blob => bytes(text).map(Value::Blob),
		ValueType::Date => parse_date(fragment()).ok().map(Value::Date),
		ValueType::Time => parse_time(fragment()).ok().map(Value::Time),
		ValueType::DateTime => parse_datetime(fragment()).ok().map(Value::DateTime),
		ValueType::Duration => parse_duration(fragment()).ok().map(Value::Duration),
		ValueType::Uuid4 => parse_uuid4(fragment()).ok().map(Value::Uuid4),
		ValueType::Uuid7 => parse_uuid7(fragment()).ok().map(Value::Uuid7),
		ValueType::IdentityId => parse_identity_id(fragment()).ok().map(Value::IdentityId),
		_ => None,
	}
}

fn is_whole(text: &str) -> bool {
	let digits = text.strip_prefix('-').unwrap_or(text);
	!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

fn whole_number(text: &str) -> Option<String> {
	if is_whole(text) {
		return Some(text.to_string());
	}
	let (sign, text) = match text.strip_prefix('-') {
		Some(text) => ("-", text),
		None => ("", text),
	};
	let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
	let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
	let digits = format!("{whole}{fraction}");
	let significant = digits.trim_end_matches('0');
	if significant.is_empty() {
		return Some("0".to_string());
	}
	let length = exponent.parse::<i64>().ok()?.checked_add(whole.len() as i64)?;
	if length > DIGITS_LIMIT {
		return None;
	}
	let zeros = usize::try_from(length.checked_sub(significant.len() as i64)?).ok()?;
	let number = format!("{significant}{}", "0".repeat(zeros));
	Some(format!("{sign}{}", number.trim_start_matches('0')))
}

fn fits_big_int(text: &str) -> bool {
	text.parse::<i128>().is_ok() || text.parse::<u128>().is_ok()
}

fn bytes(text: &str) -> Option<Blob> {
	text.strip_prefix("0x").and_then(|_| Blob::from_hex(Fragment::internal(text)).ok())
}
