// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::tag::ValueKind;
use reifydb_value::{
	error::ColumnReadReason,
	value::{
		Value, date::Date, datetime::DateTime, decimal::Decimal, dictionary::DictionaryEntryId,
		duration::Duration, time::Time,
	},
};

use crate::{
	common::buffer_check::bitvec_len,
	error::SdkError,
	flow::operator::{
		change::BorrowedColumn,
		extern_c::binding::view::{fixed_at, read_error, value_cell},
		view::BorrowedCell,
	},
};

impl<'a> BorrowedCell<'a> for &'a str {
	fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
		if col.type_code() != ValueKind::Utf8 {
			return Err(read_error::<&str>(col, ColumnReadReason::WrongType));
		}
		col.str_at(index)
	}

	fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
		match value {
			Value::Utf8(text) => Ok(Some(text.as_str())),
			Value::None {
				..
			} => Ok(None),
			_ => Err(read_error::<&str>(col, ColumnReadReason::WrongType)),
		}
	}
}

impl<'a> BorrowedCell<'a> for DictionaryEntryId {
	const READS_ENTRY_ID: bool = true;

	fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
		if col.type_code() != ValueKind::DictionaryId {
			return Err(read_error::<DictionaryEntryId>(col, ColumnReadReason::WrongType));
		}
		col.dictionary_id_at(index)
	}

	fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
		match value {
			Value::DictionaryId(id) => Ok(Some(*id)),
			Value::None {
				..
			} => Ok(None),
			_ => Err(read_error::<DictionaryEntryId>(col, ColumnReadReason::WrongType)),
		}
	}
}

impl<'a> BorrowedCell<'a> for &'a [u8] {
	fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
		if col.type_code() != ValueKind::Blob {
			return Err(read_error::<&[u8]>(col, ColumnReadReason::WrongType));
		}
		col.bytes_at(index)
	}

	fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
		match value {
			Value::Blob(blob) => Ok(Some(blob.as_bytes())),
			Value::None {
				..
			} => Ok(None),
			_ => Err(read_error::<&[u8]>(col, ColumnReadReason::WrongType)),
		}
	}
}

impl<'a> BorrowedCell<'a> for bool {
	fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
		if col.type_code() != ValueKind::Bool {
			return Err(read_error::<bool>(col, ColumnReadReason::WrongType));
		}
		bitvec_len(col.data_bytes().len(), col.row_count(), col.name())?;
		Ok(col.data_bytes().get(index / 8).map(|byte| (byte >> (index % 8)) & 1 == 1))
	}

	fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
		value_cell(value, col)
	}
}

macro_rules! widening_cell {
	($t:ty => [$($kind:ident: $source:ty),*]) => {
		impl<'a> BorrowedCell<'a> for $t {
			fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
				match col.type_code() {
					$(ValueKind::$kind => Ok(fixed_at::<$source>(col, index)?.map(<$t>::from)),)*
					_ => Err(read_error::<$t>(col, ColumnReadReason::WrongType)),
				}
			}

			fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
				value_cell(value, col)
			}
		}
	};
}

widening_cell!(u8 => [Uint1: u8]);
widening_cell!(u16 => [Uint1: u8, Uint16: u16]);
widening_cell!(u32 => [Uint1: u8, Uint16: u16, Uint32: u32]);
widening_cell!(u64 => [Uint1: u8, Uint16: u16, Uint32: u32, Uint64: u64]);
widening_cell!(u128 => [Uint1: u8, Uint16: u16, Uint32: u32, Uint64: u64, Uint128: u128]);
widening_cell!(i8 => [Int1: i8]);
widening_cell!(i16 => [Int1: i8, Int16: i16]);
widening_cell!(i32 => [Int1: i8, Int16: i16, Int32: i32]);
widening_cell!(i64 => [Int1: i8, Int16: i16, Int32: i32, Int64: i64]);
widening_cell!(i128 => [Int1: i8, Int16: i16, Int32: i32, Int64: i64, Int128: i128]);
widening_cell!(f32 => [Float32: f32]);
widening_cell!(f64 => [Float32: f32, Float64: f64]);

impl<'a> BorrowedCell<'a> for Decimal {
	fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
		let does_not_fit = || read_error::<Decimal>(col, ColumnReadReason::DoesNotFit);
		match col.type_code() {
			ValueKind::Decimal => match col.family_cell_at::<Decimal>(index)? {
				Some(decoded) => decoded.map(Some).map_err(|_| does_not_fit()),
				None => Ok(None),
			},
			ValueKind::Float64 => fixed_at::<f64>(col, index)?
				.map(|v| Decimal::from_f64(v).ok_or_else(does_not_fit))
				.transpose(),
			ValueKind::Float32 => fixed_at::<f32>(col, index)?
				.map(|v| Decimal::from_f32(v).ok_or_else(does_not_fit))
				.transpose(),
			_ => Err(read_error::<Decimal>(col, ColumnReadReason::WrongType)),
		}
	}

	fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
		value_cell(value, col)
	}
}

macro_rules! temporal_cell {
	($($t:ty => $kind:ident),*) => {$(
		impl<'a> BorrowedCell<'a> for $t {
			fn read_borrowed(col: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError> {
				if col.type_code() != ValueKind::$kind {
					return Err(read_error::<$t>(col, ColumnReadReason::WrongType));
				}
				fixed_at::<$t>(col, index)
			}

			fn read_value(value: &'a Value, col: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError> {
				value_cell(value, col)
			}
		}
	)*};
}

temporal_cell!(Date => Date, DateTime => DateTime, Time => Time, Duration => Duration);
