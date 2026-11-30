// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::{Value, constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	internal_err,
	value::column::builder::{ColumnBuilder, TypedBuilder},
};

impl ColumnBuilder {
	pub fn push_typed(&mut self, value: Value, declared: &ValueType) -> Result<(), ValueError> {
		match declared {
			ValueType::Option(inner_type) => self.push_typed_option(value, inner_type),
			_ => self.push_typed_required(value, declared),
		}
	}

	fn push_typed_option(&mut self, value: Value, inner_type: &ValueType) -> Result<(), ValueError> {
		if !self.optional {
			return internal_err!(
				"column declares Option({:?}) but its buffer is {:?}; a buffer that stops being an Option publishes a column type the schema never declared",
				inner_type,
				self.get_type()
			);
		}
		if matches!(self.inner, TypedBuilder::None(_)) || self.inner.get_type() != *inner_type {
			return internal_err!(
				"column declares Option({:?}) but its buffer holds {:?}",
				inner_type,
				self.get_type()
			);
		}
		match value {
			Value::None {
				inner: none_type,
			} => {
				if none_type != *inner_type {
					return internal_err!(
						"column declares Option({:?}) but received a none of type {:?}",
						inner_type,
						none_type
					);
				}
				self.push_none();
			}
			value => {
				let value = coerced(value, inner_type)?;
				let value_type = value.get_type();
				if !same_family(&value, inner_type) && value_type != *inner_type {
					return internal_err!(
						"column declares Option({:?}) but received a value of type {:?}",
						inner_type,
						value_type
					);
				}
				self.push_value(value);
			}
		}
		Ok(())
	}

	fn push_typed_required(&mut self, value: Value, declared: &ValueType) -> Result<(), ValueError> {
		let buffer_type = self.get_type();
		if buffer_type != *declared {
			return internal_err!("column declares {:?} but its buffer is {:?}", declared, buffer_type);
		}
		let value = coerced(value, declared)?;
		let value_type = value.get_type();
		if !same_family(&value, declared) && value_type != *declared {
			return internal_err!(
				"column declares {:?} but received a value of type {:?}; a required column can hold neither a none nor another type",
				declared,
				value_type
			);
		}
		self.push_value(value);
		Ok(())
	}
}

fn same_family(value: &Value, declared: &ValueType) -> bool {
	matches!((value, declared), (Value::Decimal(_), ValueType::Decimal { .. }))
}

fn coerced(mut value: Value, declared: &ValueType) -> Result<Value, ValueError> {
	if same_family(&value, declared) {
		TypeConstraint::unconstrained(declared.clone()).coerce(&mut value)?;
	}
	Ok(value)
}

#[cfg(test)]
mod tests;
