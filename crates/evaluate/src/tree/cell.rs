// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::discriminant, sync::Arc};

use arrow_array::{ArrayRef, LargeStringArray, NullArray, new_empty_array};
use arrow_schema::FieldRef;
use reifydb_core::{internal_error, value::column::builder::ColumnBuilder};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::ColumnView,
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	},
};

use crate::expression::compare::cast_to;

#[derive(Debug, Clone)]
pub(crate) enum Shape {
	Untyped,
	Enum(ValueType),
	Any(ValueType),
	Typed(ValueType),
}

impl Shape {
	pub(crate) fn of(field: &FieldRef) -> Result<Self, ValueError> {
		let empty = (field.clone(), new_empty_array(field.data_type()));
		let view = ColumnView::try_from(&empty)?;
		if view.is_untyped_none() {
			return Ok(Shape::Untyped);
		}
		let inner = view.get_type().inner_type().clone();
		Ok(match inner {
			ValueType::Enum(_) => Shape::Enum(inner),
			ValueType::Any | ValueType::Tuple(_) | ValueType::List(_) | ValueType::Record(_) => {
				Shape::Any(inner)
			}
			_ => Shape::Typed(inner),
		})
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
		| (Shape::Enum(_), Value::Enum(_) | Value::Utf8(_)) => Ok(()),
		(Shape::Untyped, value) => Err(internal_error!(
			"an untyped none expression answered a value of type {}",
			value.get_type()
		)),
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

pub(crate) enum Sink {
	Untyped(usize),
	Enum(Vec<Option<String>>),
	Any(ColumnBuilder),
	Typed(ColumnBuilder, ValueType),
}

impl Sink {
	pub(crate) fn new(shape: &Shape, capacity: usize) -> Self {
		match shape {
			Shape::Untyped => Sink::Untyped(0),
			Shape::Enum(_) => Sink::Enum(Vec::with_capacity(capacity)),
			Shape::Any(inner) => Sink::Any(ColumnBuilder::with_capacity(inner.clone(), capacity)),
			Shape::Typed(inner) => {
				Sink::Typed(ColumnBuilder::with_capacity(inner.clone(), capacity), inner.clone())
			}
		}
	}

	pub(crate) fn push(&mut self, value: Value) -> Result<(), ValueError> {
		match (self, value) {
			(
				Sink::Untyped(count),
				Value::None {
					..
				},
			) => *count += 1,
			(Sink::Untyped(_), value) => {
				return Err(internal_error!(
					"an untyped none expression answered a value of type {}",
					value.get_type()
				));
			}
			(
				Sink::Enum(values),
				Value::None {
					..
				},
			) => values.push(None),
			(Sink::Enum(values), Value::Enum(value)) => values.push(Some(value.variant)),
			(Sink::Enum(values), Value::Utf8(value)) => values.push(Some(value)),
			(Sink::Enum(_), value) => {
				return Err(internal_error!(
					"an enum expression answered a value of type {}",
					value.get_type()
				));
			}
			(
				Sink::Any(builder),
				Value::None {
					..
				},
			) => builder.push_none(),
			(Sink::Any(builder), Value::Any(value)) => builder.push_value(Value::Any(value)),
			(Sink::Any(builder), value) => builder.push_value(Value::Any(Box::new(value))),
			(
				Sink::Typed(builder, _),
				Value::None {
					..
				},
			) => builder.push_none(),
			(Sink::Typed(builder, inner), value) => {
				let answered = value.get_type();
				if discriminant(&answered) != discriminant(inner) {
					return Err(internal_error!(
						"an expression of type {} answered a value of type {}",
						inner,
						answered
					));
				}
				builder.push_value(value);
			}
		}
		Ok(())
	}

	pub(crate) fn finish(self, field: &FieldRef) -> (FieldRef, ArrayRef) {
		match self {
			Sink::Untyped(count) => (field.clone(), Arc::new(NullArray::new(count))),
			Sink::Enum(values) => (field.clone(), Arc::new(LargeStringArray::from(values))),
			Sink::Any(builder) | Sink::Typed(builder, _) => {
				let (built, array) = builder.finish(field.name());
				match array.data_type() == field.data_type() {
					true => (field.clone(), array),
					false => (built, array),
				}
			}
		}
	}
}

pub(crate) fn cell(shape: &Shape, field: &FieldRef, value: Value) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut sink = Sink::new(shape, 1);
	sink.push(value)?;
	Ok(sink.finish(field))
}

pub(crate) fn value_at(column: &(FieldRef, ArrayRef)) -> Result<Value, ValueError> {
	if column.1.len() != 1 {
		return Err(internal_error!("a one row kernel call answered {} rows", column.1.len()));
	}
	Ok(ColumnView::try_from(column)?.get_value(0))
}

pub(crate) fn target_value(column: &(FieldRef, ArrayRef), target: &ValueType) -> Result<Value, ValueError> {
	if ColumnView::try_from(column)?.get_type().inner_type() == target {
		return value_at(column);
	}
	let array = cast_to(column, target)?;
	value_at(&named(column.0.name(), FieldType::from(target.clone()), array))
}
