// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::from_utf8;

use reifydb_value::{
	encoding::LeBytes,
	value::{
		constraint::{Constraint, TypeConstraint, precision::Precision, scale::Scale},
		date::Date,
		decimal::Decimal,
		digest::Digest,
		duration::Duration,
		time::Time,
		value_type::ValueType,
	},
};

use crate::{
	error::DecodeError,
	reader::Reader,
	row::shape::{RowFamily, RowShape, RowShapeField},
	unscaled::read_le,
	value::decode_value,
};

impl RowShape {
	pub fn from_untrusted_layout(family: RowFamily, fields: Vec<RowShapeField>) -> Result<Self, DecodeError> {
		let data_start = family.header_size() + fields.len().div_ceil(8);
		let static_end = match fields.last() {
			Some(last) => field_end(last)?,
			None => data_start,
		};
		for field in &fields {
			check_field(field, data_start, static_end)?;
		}
		Ok(Self::from_layout(family, fields))
	}

	pub fn check_untrusted_row(&self, row: &[u8]) -> Result<(), DecodeError> {
		let static_size = self.total_static_size();
		if row.len() < static_size {
			return Err(DecodeError::InvalidData(format!(
				"row holds {} bytes, short of the {static_size} static bytes of its shape",
				row.len()
			)));
		}
		for (index, field) in self.fields().iter().enumerate() {
			if self.is_defined(row, index) && !self.is_readable(row, index) {
				return Err(DecodeError::InvalidData(format!(
					"row holds bytes in field {:?} that are no {}",
					field.name,
					field.constraint.get_type()
				)));
			}
		}
		Ok(())
	}

	fn is_readable(&self, row: &[u8], index: usize) -> bool {
		let field = &self.fields()[index];
		let start = field.offset as usize;
		let cell = &row[start..start + field.size as usize];
		match field.constraint.get_type() {
			ValueType::Utf8 => {
				self.untrusted_dynamic(row, index).is_some_and(|text| from_utf8(text).is_ok())
			}
			ValueType::Blob => self.untrusted_dynamic(row, index).is_some(),
			ValueType::Any => {
				self.untrusted_dynamic(row, index).is_some_and(|value| decode_value(value).is_ok())
			}
			ValueType::Digest {
				inner,
				accuracy,
			} => {
				let digest =
					self.untrusted_dynamic(row, index).and_then(|bytes| Digest::decode(bytes).ok());
				digest.is_some_and(|digest| {
					inner.spec().value_type == *digest.inner() && accuracy == digest.accuracy()
				})
			}
			ValueType::Date => Date::from_days_since_epoch(i32::read_le(cell)).is_some(),
			ValueType::Time => Time::from_nanos_since_midnight(u64::read_le(cell)).is_some(),
			ValueType::Duration => is_duration(cell),
			ValueType::Decimal {
				precision,
				scale,
			} => is_decimal(cell, precision, scale),
			_ => true,
		}
	}

	fn untrusted_dynamic<'row>(&self, row: &'row [u8], index: usize) -> Option<&'row [u8]> {
		let (offset, length) = self.read_dynamic_ref(row, index)?;
		let start = self.dynamic_section_start().checked_add(offset)?;
		row.get(start..start.checked_add(length)?)
	}
}

fn is_duration(cell: &[u8]) -> bool {
	let mut reader = Reader::new(cell);
	let (Ok(months), Ok(days), Ok(nanos)) = (reader.i32(), reader.i32(), reader.i64()) else {
		return false;
	};
	Duration::new(months, days, nanos).is_ok()
}

fn is_decimal(cell: &[u8], precision: Precision, scale: Scale) -> bool {
	Decimal::from_parts(read_le(cell), scale.value(), precision).is_some()
}

fn field_end(field: &RowShapeField) -> Result<usize, DecodeError> {
	let end = field.offset.checked_add(field.size).and_then(|end| usize::try_from(end).ok());
	end.ok_or_else(|| {
		DecodeError::InvalidData(format!(
			"shape field {:?} at {} of {} bytes ends past what a row can hold",
			field.name, field.offset, field.size
		))
	})
}

fn check_field(field: &RowShapeField, data_start: usize, static_end: usize) -> Result<(), DecodeError> {
	let end = field_end(field)?;
	let starts_early = usize::try_from(field.offset).is_ok_and(|offset| offset < data_start);
	if starts_early || end > static_end {
		return Err(DecodeError::InvalidData(format!(
			"shape field {:?} spans {}..{end}, outside {data_start}..{static_end}",
			field.name, field.offset
		)));
	}
	let Some(stored) = stored_size(&field.constraint) else {
		return Err(DecodeError::InvalidData(format!(
			"shape field {:?} of type {} cannot be stored in a row",
			field.name,
			field.constraint.get_type()
		)));
	};
	if usize::try_from(field.size) != Ok(stored) {
		return Err(DecodeError::InvalidData(format!(
			"shape field {:?} is {} bytes wide, its type needs {stored}",
			field.name, field.size
		)));
	}
	Ok(())
}

fn stored_size(constraint: &TypeConstraint) -> Option<usize> {
	let storable = match (constraint.get_type(), constraint.constraint()) {
		(ValueType::Enum(_) | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_), _) => false,
		(ValueType::DictionaryId(_), Some(Constraint::Dictionary(_, id_type))) => matches!(
			id_type,
			ValueType::Uint8
				| ValueType::Uint16 | ValueType::Uint32
				| ValueType::Uint64 | ValueType::Uint128
		),
		_ => true,
	};
	storable.then(|| constraint.storage_type().size())
}
