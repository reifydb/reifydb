// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

impl Value {
	pub fn adopt(self, slot: &ValueType) -> Result<Value, ValueError> {
		Ok(match (self, slot) {
			(
				Value::None {
					inner: ValueType::Any,
				},
				_,
			) => Value::none_of(*slot),
			(value @ (Value::List(..) | Value::Record(..) | Value::Tuple(..)), _)
				if !value.adoptable(slot) =>
			{
				value
			}
			(Value::List(items, _), ValueType::List(slot_element)) => {
				let element = slot_element.spec().value_type;
				Value::List(
					items.into_iter().map(|item| item.adopt(&element)).collect::<Result<_, _>>()?,
					*slot_element,
				)
			}
			(Value::Record(fields, _), ValueType::Record(slot_fields)) => Value::Record(
				fields.into_iter()
					.zip(slot_fields.fields())
					.map(|((name, value), (_, spec))| Ok((name, value.adopt(&spec.value_type)?)))
					.collect::<Result<_, ValueError>>()?,
				*slot_fields,
			),
			(Value::Tuple(items, _), ValueType::Tuple(slot_elements)) => Value::Tuple(
				items.into_iter()
					.zip(slot_elements.elements())
					.map(|(item, spec)| item.adopt(&spec.value_type))
					.collect::<Result<_, _>>()?,
				*slot_elements,
			),
			(
				Value::Decimal(decimal),
				ValueType::Decimal {
					precision,
					scale,
				},
			) => Value::Decimal(decimal.fits(precision.value(), scale.value()).ok_or_else(|| {
				ValueError::from(TypeError::NumberOutOfRange {
					target: *slot,
					fragment: Fragment::None,
					descriptor: None,
				})
			})?),
			(value, _) => value,
		})
	}

	fn adoptable(&self, slot: &ValueType) -> bool {
		match (self, slot) {
			(
				Value::None {
					inner: ValueType::Any,
				},
				_,
			) => true,
			(Value::List(items, _), ValueType::List(element)) => {
				let element = element.spec().value_type;
				items.iter().all(|item| item.adoptable(&element))
			}
			(Value::Record(fields, _), ValueType::Record(specs)) => {
				let specs = specs.fields();
				fields.len() == specs.len()
					&& fields.iter().zip(specs).all(|((name, value), (declared_name, spec))| {
						name == declared_name && value.adoptable(&spec.value_type)
					})
			}
			(Value::Tuple(items, _), ValueType::Tuple(specs)) => {
				let specs = specs.elements();
				items.len() == specs.len()
					&& items.iter().zip(specs).all(|(item, spec)| item.adoptable(&spec.value_type))
			}
			(value, slot) => value.fits(slot),
		}
	}
}

impl Value {
	pub fn fits(&self, declared: &ValueType) -> bool {
		match (self, declared) {
			(
				Value::Decimal(_),
				ValueType::Decimal {
					..
				},
			) => true,
			(Value::List(items, _), ValueType::List(spec)) => {
				let spec = spec.spec();
				items.iter().all(|item| item.fits_spec(&spec))
			}
			(Value::Record(fields, _), ValueType::Record(specs)) => {
				let specs = specs.fields();
				fields.len() == specs.len()
					&& fields.iter().zip(specs).all(|((name, value), (declared_name, spec))| {
						name == declared_name && value.fits_spec(spec)
					})
			}
			(Value::Tuple(items, _), ValueType::Tuple(specs)) => {
				let specs = specs.elements();
				items.len() == specs.len()
					&& items.iter().zip(specs).all(|(item, spec)| item.fits_spec(spec))
			}
			_ => self.get_type() == *declared,
		}
	}

	fn fits_spec(&self, spec: &TypeSpec) -> bool {
		match self {
			Value::None {
				..
			} => spec.optional,
			value => value.fits(&spec.value_type),
		}
	}
}
