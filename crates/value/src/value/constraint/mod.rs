// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::{
	error::{ConstraintKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value, constraint::bytes::FieldBytes, dictionary::DictionaryId, sumtype::SumTypeId,
		value_type::ValueType,
	},
};

pub mod arg_count;
pub mod bytes;
pub mod precision;
pub mod scale;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypeConstraint {
	base_type: ValueType,
	optional: bool,
	constraint: Option<Constraint>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Constraint {
	BytesMax(FieldBytes),

	Dictionary(DictionaryId, ValueType),

	SumType(SumTypeId),
}

impl TypeConstraint {
	pub const fn unconstrained(ty: ValueType) -> Self {
		Self {
			base_type: ty,
			optional: false,
			constraint: None,
		}
	}

	pub const fn optional(ty: ValueType) -> Self {
		Self {
			base_type: ty,
			optional: true,
			constraint: None,
		}
	}

	pub fn with_constraint(ty: ValueType, constraint: Constraint) -> Self {
		Self {
			base_type: ty,
			optional: false,
			constraint: Some(constraint),
		}
	}

	pub fn dictionary(dictionary_id: DictionaryId, id_type: ValueType) -> Self {
		Self {
			base_type: ValueType::DictionaryId,
			optional: false,
			constraint: Some(Constraint::Dictionary(dictionary_id, id_type)),
		}
	}

	pub fn sumtype(id: SumTypeId) -> Self {
		Self {
			base_type: ValueType::Uint8,
			optional: false,
			constraint: Some(Constraint::SumType(id)),
		}
	}

	pub fn optional_with_constraint(ty: ValueType, constraint: Constraint) -> Self {
		Self {
			base_type: ty,
			optional: true,
			constraint: Some(constraint),
		}
	}

	pub fn optional_dictionary(dictionary_id: DictionaryId, id_type: ValueType) -> Self {
		Self {
			base_type: ValueType::DictionaryId,
			optional: true,
			constraint: Some(Constraint::Dictionary(dictionary_id, id_type)),
		}
	}

	pub fn optional_sumtype(id: SumTypeId) -> Self {
		Self {
			base_type: ValueType::Uint8,
			optional: true,
			constraint: Some(Constraint::SumType(id)),
		}
	}

	pub fn get_type(&self) -> ValueType {
		self.base_type.clone()
	}

	pub fn storage_type(&self) -> ValueType {
		match (&self.base_type, &self.constraint) {
			(ValueType::DictionaryId, Some(Constraint::Dictionary(_, id_type))) => id_type.clone(),
			_ => self.base_type.clone(),
		}
	}

	pub fn is_optional(&self) -> bool {
		self.optional
	}

	pub fn constraint(&self) -> &Option<Constraint> {
		&self.constraint
	}

	pub fn coerce(&self, value: &mut Value) -> Result<(), ValueError> {
		let value_type = value.get_type();
		if !value.is_none() && !same_family(&value_type, &self.base_type) {
			unimplemented!()
		}

		if value.is_none() {
			if self.optional {
				return Ok(());
			} else {
				return Err(TypeError::ConstraintViolation {
					kind: ConstraintKind::NoneNotAllowed {
						column_type: self.base_type.clone(),
					},
					message: format!(
						"Cannot insert none into non-optional column of type {}. Declare the column as Option({}) to allow none values.",
						self.base_type, self.base_type
					),
					fragment: Fragment::None,
				}
				.into());
			}
		}

		match (&self.base_type, &self.constraint) {
			(ValueType::Utf8, Some(Constraint::BytesMax(max))) => {
				if let Value::Utf8(s) = value {
					let byte_len = s.len();
					let bytes_max: FieldBytes = *max;
					if byte_len > bytes_max.bytes() as usize {
						return Err(TypeError::ConstraintViolation {
							kind: ConstraintKind::Utf8BytesMax {
								actual: byte_len,
								max: bytes_max.bytes() as usize,
							},
							message: format!(
								"UTF8 value exceeds maximum byte length: {} bytes (max: {} bytes)",
								byte_len, bytes_max
							),
							fragment: Fragment::None,
						}
						.into());
					}
				}
			}
			(ValueType::Blob, Some(Constraint::BytesMax(max))) => {
				if let Value::Blob(blob) = value {
					let byte_len = blob.len();
					let bytes_max: FieldBytes = *max;
					if byte_len > bytes_max.bytes() as usize {
						return Err(TypeError::ConstraintViolation {
							kind: ConstraintKind::BlobBytesMax {
								actual: byte_len,
								max: bytes_max.bytes() as usize,
							},
							message: format!(
								"BLOB value exceeds maximum byte length: {} bytes (max: {} bytes)",
								byte_len, bytes_max
							),
							fragment: Fragment::None,
						}
						.into());
					}
				}
			}
			(
				ValueType::Decimal {
					precision,
					scale,
				},
				_,
			) => {
				if let Value::Decimal(decimal) = value {
					if decimal.scale() > scale.value() && decimal.rescale(scale.value()).is_none() {
						return Err(TypeError::ConstraintViolation {
							kind: ConstraintKind::DecimalScale {
								actual: decimal.scale(),
								max: scale.value(),
							},
							message: format!(
								"DECIMAL value {} has more fraction digits than the column scale {}",
								decimal,
								scale.value()
							),
							fragment: Fragment::None,
						}
						.into());
					}
					let digits = decimal.digits().saturating_sub(decimal.scale()) + scale.value();
					let rescaled = match decimal.fits(precision.value(), scale.value()) {
						Some(rescaled) => rescaled,
						None => {
							return Err(precision_violation(
								ConstraintKind::DecimalPrecision {
									actual: digits,
									max: precision.value(),
								},
								"DECIMAL",
								digits,
								precision.value(),
							));
						}
					};
					*decimal = rescaled;
				}
			}

			_ => {}
		}

		Ok(())
	}

	pub fn is_unconstrained(&self) -> bool {
		self.constraint.is_none()
	}

	#[allow(clippy::inherent_to_string)]
	pub fn to_string(&self) -> String {
		let bare = match &self.constraint {
			None => format!("{}", self.base_type),
			Some(Constraint::BytesMax(max)) => {
				format!("{}({})", self.base_type, max)
			}
			Some(Constraint::Dictionary(dict_id, id_type)) => {
				format!("DictionaryId(dict={}, {})", dict_id, id_type)
			}
			Some(Constraint::SumType(id)) => {
				format!("SumType({})", id)
			}
		};
		if self.optional {
			format!("Option({bare})")
		} else {
			bare
		}
	}
}

fn same_family(value_type: &ValueType, column_type: &ValueType) -> bool {
	match (value_type, column_type) {
		(
			ValueType::Decimal {
				..
			},
			ValueType::Decimal {
				..
			},
		) => true,
		_ => value_type == column_type,
	}
}

fn precision_violation(kind: ConstraintKind, name: &str, actual: u8, max: u8) -> ValueError {
	TypeError::ConstraintViolation {
		kind,
		message: format!("{} value exceeds maximum precision: {} digits (max: {} digits)", name, actual, max),
		fragment: Fragment::None,
	}
	.into()
}

#[cfg(test)]
pub mod tests;
