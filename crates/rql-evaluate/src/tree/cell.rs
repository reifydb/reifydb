// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::discriminant;

use reifydb_model::internal_error;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

#[derive(Debug, Clone)]
pub(crate) enum Shape {
	Untyped,
	Enum(ValueType),
	Any(ValueType),
	Typed(ValueType),
}

impl Shape {
	pub(crate) fn of(field_type: &FieldType) -> Self {
		let inner = field_type.value_type.clone();
		match inner {
			ValueType::Enum(_) => Shape::Enum(inner),
			ValueType::Any => Shape::Any(inner),
			_ => Shape::Typed(inner),
		}
	}

	pub(crate) fn value_type(&self) -> Option<&ValueType> {
		match self {
			Shape::Untyped => None,
			Shape::Enum(inner) | Shape::Any(inner) | Shape::Typed(inner) => Some(inner),
		}
	}

	pub(crate) fn none(&self) -> Value {
		match self {
			Shape::Untyped => Value::none(),
			Shape::Enum(inner) | Shape::Any(inner) | Shape::Typed(inner) => Value::None {
				inner: inner.clone(),
			},
		}
	}
}

pub(crate) fn conforms(shape: &Shape, value: &Value) -> Result<(), ValueError> {
	match (shape, value) {
		(
			_,
			Value::None {
				..
			},
		)
		| (Shape::Any(_), _)
		| (Shape::Enum(_), Value::Enum(..) | Value::Utf8(_)) => Ok(()),
		(Shape::Untyped, value) => {
			Err(internal_error!("an untyped none expression answered a value of type {}", value.get_type()))
		}
		(Shape::Enum(_), value) => {
			Err(internal_error!("an enum expression answered a value of type {}", value.get_type()))
		}
		(Shape::Typed(inner), value) => match discriminant(&value.get_type()) == discriminant(inner) {
			true => Ok(()),
			false => Err(internal_error!(
				"an expression of type {} answered a value of type {}",
				inner,
				value.get_type()
			)),
		},
	}
}

pub(crate) fn refit(value: Value, shape: &Shape) -> Result<Value, ValueError> {
	match (value, shape) {
		(
			Value::Decimal(value),
			Shape::Typed(
				target @ ValueType::Decimal {
					precision,
					scale,
				},
			),
		) => Ok(Value::Decimal(value.fits(precision.value(), scale.value()).ok_or_else(|| {
			ValueError::from(TypeError::NumberOutOfRange {
				target: target.clone(),
				fragment: Fragment::None,
				descriptor: None,
			})
		})?)),
		(value, _) => Ok(value),
	}
}
