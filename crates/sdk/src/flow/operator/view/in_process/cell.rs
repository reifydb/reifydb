// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::type_name, borrow::Cow};

use reifydb_codec::row::{
	layout::LayoutColumn,
	view::{Row, RowSlot},
};
use reifydb_model::internal_error;
use reifydb_value::{
	error::ColumnReadReason,
	value::{
		Value, date::Date, datetime::DateTime, decimal::Decimal, dictionary::DictionaryEntryId,
		duration::Duration, time::Time, value_type::ValueType,
	},
};

use crate::{
	error::SdkError,
	flow::operator::view::{RowCell, ViewCell, in_process::Entries},
};

pub(crate) fn cell<'r>(row: &'r Row, column: &LayoutColumn, position: usize) -> Result<RowCell<'r>, SdkError> {
	if row.bases().is_empty() {
		return overlay_cell(row, column, position);
	}
	match column.slot {
		RowSlot::Overlay(index) => overlay_cell(row, column, usize::from(index)),
		RowSlot::Base {
			base,
			index,
		} => {
			let Some(base) = row.bases().get(usize::from(base)) else {
				return Err(missing_cell(column));
			};
			let shape = base.shape();
			let bytes: &[u8] = base.bytes().as_ref();
			let index = usize::from(index);
			let Some(field) = shape.get_field(index) else {
				return Err(missing_cell(column));
			};
			if !shape.is_defined(bytes, index) {
				return Ok(RowCell::None);
			}
			Ok(match field.constraint.get_type() {
				ValueType::Utf8 => RowCell::Text(shape.get_utf8(bytes, index)),
				ValueType::Blob => RowCell::Bytes(shape.get_blob_slice(bytes, index)),
				_ => RowCell::Value(Cow::Owned(shape.get_value(bytes, index))),
			})
		}
		RowSlot::Header {
			base,
			..
		} => match row.bases().get(usize::from(base)) {
			Some(_) => Ok(RowCell::Value(Cow::Owned(row.value(column.slot)))),
			None => Err(missing_cell(column)),
		},
	}
}

fn overlay_cell<'r>(row: &'r Row, column: &LayoutColumn, index: usize) -> Result<RowCell<'r>, SdkError> {
	match row.overlay().get(index) {
		Some(value) => Ok(RowCell::Value(Cow::Borrowed(value))),
		None => Err(missing_cell(column)),
	}
}

fn missing_cell(column: &LayoutColumn) -> SdkError {
	SdkError::InvalidInput(format!("a row carries no cell for column {} at {:?}", column.name, column.slot))
}

fn column_type(column: &LayoutColumn) -> ValueType {
	column.field_type.value_type.clone()
}

pub(crate) fn column_read<T: ?Sized>(column: &LayoutColumn, reason: ColumnReadReason) -> SdkError {
	SdkError::ColumnRead {
		column: column.name.clone(),
		column_type: column_type(column),
		target: type_name::<T>(),
		reason,
	}
}

pub(crate) fn read_cell<'r, T: ViewCell<'r>>(
	row: &'r Row,
	column: &LayoutColumn,
	position: usize,
	entries: Entries<'r>,
) -> Result<Option<T>, SdkError> {
	let found = cell(row, column, position)?;
	let resolved = match entries.filter(|_| !T::READS_ENTRY_ID) {
		None => found,
		Some(entries) => match found.value().map_err(|reason| column_read::<T>(column, reason))? {
			None => RowCell::None,
			Some(Value::DictionaryId(id, _)) => match entries.get(id) {
				Some(value) => RowCell::Value(Cow::Borrowed(value)),
				None => return Err(missing_entry(column, id)),
			},
			Some(_) => return Err(column_read::<T>(column, ColumnReadReason::WrongType)),
		},
	};
	let declared = declared_decimal(resolved, column).map_err(|reason| column_read::<T>(column, reason))?;
	T::read_cell(declared).map_err(|reason| column_read::<T>(column, reason))
}

fn declared_decimal<'r>(cell: RowCell<'r>, column: &LayoutColumn) -> Result<RowCell<'r>, ColumnReadReason> {
	let ValueType::Decimal {
		precision,
		scale,
	} = column.field_type.value_type
	else {
		return Ok(cell);
	};
	let adopted = match cell.value()? {
		Some(Value::Decimal(decimal)) => {
			Some(decimal.fits(precision.value(), scale.value()).ok_or(ColumnReadReason::DoesNotFit)?)
		}
		_ => None,
	};
	Ok(match adopted {
		Some(decimal) => RowCell::Value(Cow::Owned(Value::Decimal(decimal))),
		None => cell,
	})
}

pub(crate) fn missing_entry(column: &LayoutColumn, id: &DictionaryEntryId) -> SdkError {
	SdkError::Engine(internal_error!("column {} has no dictionary entry for id {}", column.name, id.to_u128()))
}

impl<'a> ViewCell<'a> for &'a str {
	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
		match cell {
			RowCell::None => Ok(None),
			RowCell::Text(text) => Ok(Some(text)),
			RowCell::Value(Cow::Borrowed(Value::Utf8(text))) => Ok(Some(text.as_str())),
			RowCell::Value(Cow::Borrowed(Value::Enum(variant, _))) => Ok(Some(variant.variant.as_str())),
			cell => match cell.value()? {
				None => Ok(None),
				Some(_) => Err(ColumnReadReason::WrongType),
			},
		}
	}
}

impl<'a> ViewCell<'a> for &'a [u8] {
	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
		match cell {
			RowCell::None => Ok(None),
			RowCell::Bytes(bytes) => Ok(Some(bytes)),
			RowCell::Value(Cow::Borrowed(Value::Blob(blob))) => Ok(Some(blob.as_bytes())),
			cell => match cell.value()? {
				None => Ok(None),
				Some(_) => Err(ColumnReadReason::WrongType),
			},
		}
	}
}

impl<'a> ViewCell<'a> for DictionaryEntryId {
	const READS_ENTRY_ID: bool = true;

	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
		match cell.value()? {
			None => Ok(None),
			Some(Value::DictionaryId(id, _)) => Ok(Some(*id)),
			Some(_) => Err(ColumnReadReason::WrongType),
		}
	}
}

macro_rules! value_cell {
	($t:ty => [$($variant:ident),*]) => {
		impl<'a> ViewCell<'a> for $t {
			fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
				match cell.value()? {
					None => Ok(None),
					$(Some(Value::$variant(value)) => Ok(Some(<$t>::from(*value))),)*
					Some(_) => Err(ColumnReadReason::WrongType),
				}
			}
		}
	};
}

value_cell!(bool => [Bool]);

value_cell!(u8 => [Uint8]);

value_cell!(u16 => [Uint8, Uint16]);

value_cell!(u32 => [Uint8, Uint16, Uint32]);

value_cell!(u64 => [Uint8, Uint16, Uint32, Uint64]);

value_cell!(u128 => [Uint8, Uint16, Uint32, Uint64, Uint128]);

value_cell!(i8 => [Int8]);

value_cell!(i16 => [Int8, Int16]);

value_cell!(i32 => [Int8, Int16, Int32]);

value_cell!(i64 => [Int8, Int16, Int32, Int64]);

value_cell!(i128 => [Int8, Int16, Int32, Int64, Int128]);

value_cell!(Date => [Date]);

value_cell!(DateTime => [DateTime]);

value_cell!(Time => [Time]);

value_cell!(Duration => [Duration]);

impl<'a> ViewCell<'a> for f32 {
	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
		match cell.value()? {
			None => Ok(None),
			Some(Value::Float32(value)) => Ok(Some(value.value())),
			Some(_) => Err(ColumnReadReason::WrongType),
		}
	}
}

impl<'a> ViewCell<'a> for f64 {
	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
		match cell.value()? {
			None => Ok(None),
			Some(Value::Float32(value)) => Ok(Some(f64::from(value.value()))),
			Some(Value::Float64(value)) => Ok(Some(value.value())),
			Some(_) => Err(ColumnReadReason::WrongType),
		}
	}
}

impl<'a> ViewCell<'a> for Decimal {
	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason> {
		match cell.value()? {
			None => Ok(None),
			Some(Value::Decimal(value)) => Ok(Some(value.clone())),
			Some(Value::Float64(value)) => {
				Decimal::from_f64(value.value()).map(Some).ok_or(ColumnReadReason::DoesNotFit)
			}
			Some(Value::Float32(value)) => {
				Decimal::from_f32(value.value()).map(Some).ok_or(ColumnReadReason::DoesNotFit)
			}
			Some(_) => Err(ColumnReadReason::WrongType),
		}
	}
}
