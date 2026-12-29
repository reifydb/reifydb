// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use postcard::{from_bytes, to_allocvec};
use reifydb_codec::row::shape::RowShape;
use reifydb_model::error::CoreError;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::TypeConstraint,
		decimal::{
			Decimal,
			widen::{integer_digits, widened_decimal},
		},
		digest::Digest,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::queue::claim::columns::decodes;

pub(crate) enum Cell {
	None,
	Value(Value),
	Decimal(I256),
}

pub(crate) struct Payload {
	base: ValueType,
	optional: bool,
	pub(crate) cells: Vec<Cell>,
}

impl Payload {
	pub(crate) fn new(stored: TypeSpec, capacity: usize) -> Self {
		let base = match &stored.value_type {
			ValueType::Enum(_) => unreachable!("enum columns are only made at the result edge"),
			other => other.clone(),
		};
		Self {
			base,
			optional: stored.optional,
			cells: Vec::with_capacity(capacity),
		}
	}

	fn get_type(&self) -> TypeSpec {
		TypeSpec {
			value_type: self.base.clone(),
			optional: self.optional,
		}
	}

	pub(crate) fn push_none(&mut self) {
		self.cells.push(Cell::None);
		self.optional = true;
	}

	pub(crate) fn push_cell(
		&mut self,
		name: &str,
		shape: &RowShape,
		index: usize,
		row: &[u8],
	) -> Result<(), ValueError> {
		if !shape.is_defined(row, index) {
			self.push_none();
			return Ok(());
		}
		let field = shape.fields()[index].constraint.get_type();
		if !decodes(&self.base, &field) {
			return Err(CoreError::ResultSetError {
				message: format!(
					"type mismatch for column '{}'({}): incompatible with value {}",
					name,
					self.get_type(),
					field
				),
			}
			.into());
		}
		self.push_value(shape.get_value(row, index));
		Ok(())
	}

	pub(crate) fn push_value(&mut self, value: Value) {
		match value {
			Value::None {
				..
			} => self.push_none(),
			Value::Decimal(decimal) => match self.base {
				ValueType::Decimal {
					..
				} => self.push_decimal(decimal),
				_ => panic!("a Decimal value does not fit the {} column it is pushed into", self.base),
			},
			Value::Any(inner) => self.push_any(*inner),
			any @ (Value::Type(_) | Value::List(..) | Value::Record(..) | Value::Tuple(..)) => {
				self.push_any(any)
			}
			Value::Digest(digest) => {
				if digest.value_type() != self.base {
					panic!(
						"a {} value does not fit the {} column it is pushed into",
						digest.value_type(),
						self.base
					);
				}
				let row = digest.encode();
				let reloaded = Digest::decode(&row)
					.unwrap_or_else(|error| panic!("corrupt Digest row {row:02x?}: {error}"));
				self.cells.push(Cell::Value(Value::Digest(Box::new(reloaded))));
			}
			plain => {
				if plain.get_type() != self.base {
					panic!(
						"a {} value does not fit the {} column it is pushed into",
						plain.get_type(),
						self.base
					);
				}
				self.cells.push(Cell::Value(plain));
			}
		}
	}

	fn push_decimal(&mut self, value: Decimal) {
		let ValueType::Decimal {
			precision,
			scale,
		} = self.base.clone()
		else {
			unreachable!("decimal cells only go to a decimal column");
		};
		if let Some(fitted) = value.fits(precision.value(), scale.value()) {
			self.cells.push(Cell::Decimal(fitted.unscaled()));
			return;
		}
		let existing: Vec<Decimal> = self
			.cells
			.iter()
			.map(|cell| {
				let unscaled = match cell {
					Cell::Decimal(unscaled) => *unscaled,
					_ => I256::ZERO,
				};
				Decimal::from_parts(unscaled, scale.value(), precision)
					.expect("a decimal builder holds only valid decimals")
			})
			.collect();
		let held = existing.iter().map(integer_digits).max().unwrap_or(0);
		let (wide_precision, wide_scale) = widened_decimal(precision, scale, held, &value);
		let round = |decimal: &Decimal| {
			decimal.round_to_scale(wide_scale.value())
				.expect("rounding never adds a whole digit past the widest value")
		};
		for (cell, decimal) in self.cells.iter_mut().zip(&existing) {
			if let Cell::Decimal(unscaled) = cell {
				*unscaled = round(decimal).unscaled();
			}
		}
		self.base = ValueType::decimal(wide_precision, wide_scale);
		self.cells.push(Cell::Decimal(round(&value).unscaled()));
	}

	fn push_any(&mut self, inner: Value) {
		if !matches!(
			self.base,
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
		) {
			unreachable!("Cannot push Any value to non-Any column");
		}
		if let Value::None {
			..
		} = inner
		{
			panic!("an Any cell can not hold a none, row {} must be a none cell", self.cells.len());
		}
		let row = to_allocvec(&inner).expect("postcard serialization of a Value is total");
		let reloaded = match from_bytes(&row) {
			Ok(Value::None {
				..
			}) => panic!("corrupt Any row {row:02x?}: an encoded none, a none is a none cell"),
			Ok(value) => value,
			Err(error) => panic!("corrupt Any row {row:02x?}: {error}"),
		};
		self.cells.push(Cell::Value(Value::from_any_cell(reloaded, Some(&self.base))));
	}

	pub(crate) fn finish(self) -> (ValueType, Vec<Value>) {
		let decimal = match self.base {
			ValueType::Decimal {
				precision,
				scale,
			} => Some((precision, scale.value())),
			_ => None,
		};
		let none = Value::None {
			inner: self.base.clone(),
		};
		let values = self
			.cells
			.into_iter()
			.map(|cell| match cell {
				Cell::None => none.clone(),
				Cell::Value(value) => value,
				Cell::Decimal(unscaled) => {
					let (precision, scale) =
						decimal.expect("decimal cells only go to a decimal column");
					Value::Decimal(
						Decimal::from_parts(unscaled, scale, precision)
							.expect("a decimal array holds only valid decimals"),
					)
				}
			})
			.collect();
		(self.base, values)
	}
}

pub(crate) fn constraint_type_spec(constraint: &TypeConstraint) -> TypeSpec {
	TypeSpec {
		value_type: constraint.get_type(),
		optional: constraint.is_optional(),
	}
}
