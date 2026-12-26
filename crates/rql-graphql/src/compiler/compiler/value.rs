// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_model::interface::catalog::column::Column;
use reifydb_value::value::{
	Value, constraint::Constraint, ordered_f32::OrderedF32, ordered_f64::OrderedF64, value_type::ValueType,
};

use crate::{
	compiler::compiler::CompilerError,
	document::{position::Positioned, value::Value as GraphqlValue},
};

pub(crate) fn literal_value(value: &Positioned<GraphqlValue>, column: &Column) -> Result<Value, CompilerError> {
	let ty = column.constraint.get_type();
	let converted = match ty {
		_ if matches!(column.constraint.constraint(), Some(Constraint::SumType(_))) => {
			return Err(unsupported_type(value, column, ty));
		}
		ValueType::Bool => match &value.node {
			GraphqlValue::Boolean(boolean) => Some(Value::Bool(*boolean)),
			_ => None,
		},
		ValueType::Utf8 => match &value.node {
			GraphqlValue::String(text) => Some(Value::Utf8(text.clone())),
			_ => None,
		},
		ValueType::Int8 => number(value).map(Value::Int8),
		ValueType::Int16 => number(value).map(Value::Int16),
		ValueType::Int32 => number(value).map(Value::Int32),
		ValueType::Int64 => number(value).map(Value::Int64),
		ValueType::Uint8 => number(value).map(Value::Uint8),
		ValueType::Uint16 => number(value).map(Value::Uint16),
		ValueType::Uint32 => number(value).map(Value::Uint32),
		ValueType::Uint64 => number(value).map(Value::Uint64),
		ValueType::Float32 => number::<f32>(value)
			.filter(|float| float.is_finite())
			.and_then(|float| OrderedF32::try_from(float).ok())
			.map(Value::Float32),
		ValueType::Float64 => number::<f64>(value)
			.filter(|float| float.is_finite())
			.and_then(|float| OrderedF64::try_from(float).ok())
			.map(Value::Float64),
		_ => return Err(unsupported_type(value, column, ty)),
	};
	converted.ok_or_else(|| CompilerError::WrongValue {
		expected: format!("a value of the type {ty}"),
		pos: value.pos,
	})
}

fn number<T: FromStr>(value: &Positioned<GraphqlValue>) -> Option<T> {
	match &value.node {
		GraphqlValue::Number(number) => number.parse().ok(),
		_ => None,
	}
}

fn unsupported_type(value: &Positioned<GraphqlValue>, column: &Column, ty: ValueType) -> CompilerError {
	CompilerError::UnsupportedType {
		column: column.name.clone(),
		ty,
		pos: value.pos,
	}
}
