// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod in_process;

use reifydb_codec::tag::{TypeTag, ValueKind};
use reifydb_value::value::{
	date::Date, datetime::DateTime, decimal::Decimal, dictionary::DictionaryEntryId, duration::Duration,
	time::Time, value_type::ValueType,
};

use crate::{
	error::SdkError,
	flow::operator::{column::operator::OperatorColumn, view::ColumnsView},
};

pub trait ColumnWriter<T: ?Sized> {
	fn push(&mut self, value: &T) -> Result<(), SdkError>;
	fn push_none(&mut self) -> Result<(), SdkError>;
}

impl<T: ?Sized, W: ColumnWriter<T> + ?Sized> ColumnWriter<T> for &mut W {
	#[inline]
	fn push(&mut self, value: &T) -> Result<(), SdkError> {
		(**self).push(value)
	}

	#[inline]
	fn push_none(&mut self) -> Result<(), SdkError> {
		(**self).push_none()
	}
}

pub trait RowSink {
	fn u8_column(&mut self, col: usize) -> Result<impl ColumnWriter<u8> + '_, SdkError>;
	fn u16_column(&mut self, col: usize) -> Result<impl ColumnWriter<u16> + '_, SdkError>;
	fn u32_column(&mut self, col: usize) -> Result<impl ColumnWriter<u32> + '_, SdkError>;
	fn u64_column(&mut self, col: usize) -> Result<impl ColumnWriter<u64> + '_, SdkError>;
	fn u128_column(&mut self, col: usize) -> Result<impl ColumnWriter<u128> + '_, SdkError>;
	fn i8_column(&mut self, col: usize) -> Result<impl ColumnWriter<i8> + '_, SdkError>;
	fn i16_column(&mut self, col: usize) -> Result<impl ColumnWriter<i16> + '_, SdkError>;
	fn i32_column(&mut self, col: usize) -> Result<impl ColumnWriter<i32> + '_, SdkError>;
	fn i64_column(&mut self, col: usize) -> Result<impl ColumnWriter<i64> + '_, SdkError>;
	fn i128_column(&mut self, col: usize) -> Result<impl ColumnWriter<i128> + '_, SdkError>;
	fn f32_column(&mut self, col: usize) -> Result<impl ColumnWriter<f32> + '_, SdkError>;
	fn f64_column(&mut self, col: usize) -> Result<impl ColumnWriter<f64> + '_, SdkError>;
	fn date_column(&mut self, col: usize) -> Result<impl ColumnWriter<Date> + '_, SdkError>;
	fn datetime_column(&mut self, col: usize) -> Result<impl ColumnWriter<DateTime> + '_, SdkError>;
	fn time_column(&mut self, col: usize) -> Result<impl ColumnWriter<Time> + '_, SdkError>;
	fn duration_column(&mut self, col: usize) -> Result<impl ColumnWriter<Duration> + '_, SdkError>;
	fn bool_column(&mut self, col: usize) -> Result<impl ColumnWriter<bool> + '_, SdkError>;
	fn utf8_column(&mut self, col: usize) -> Result<impl ColumnWriter<str> + '_, SdkError>;
	fn blob_column(&mut self, col: usize) -> Result<impl ColumnWriter<[u8]> + '_, SdkError>;
	fn decimal_column(&mut self, col: usize) -> Result<impl ColumnWriter<Decimal> + '_, SdkError>;
	fn dictionary_id_column(&mut self, col: usize) -> Result<impl ColumnWriter<DictionaryEntryId> + '_, SdkError>;
	fn push_none(&mut self, col: usize) -> Result<(), SdkError>;
	fn pass_through(
		&mut self,
		col: usize,
		input: &impl ColumnsView,
		name: &str,
		mask: &[bool],
	) -> Result<(), SdkError>;

	fn push_u8(&mut self, col: usize, v: u8) -> Result<(), SdkError> {
		self.u8_column(col)?.push(&v)
	}
	fn push_u64(&mut self, col: usize, v: u64) -> Result<(), SdkError> {
		self.u64_column(col)?.push(&v)
	}
	fn push_f64(&mut self, col: usize, v: f64) -> Result<(), SdkError> {
		self.f64_column(col)?.push(&v)
	}
	fn push_bool(&mut self, col: usize, v: bool) -> Result<(), SdkError> {
		self.bool_column(col)?.push(&v)
	}
	fn push_utf8(&mut self, col: usize, v: &str) -> Result<(), SdkError> {
		self.utf8_column(col)?.push(v)
	}
}

pub(crate) struct NoneOnNan<W>(pub(crate) W);

impl<F: Copy + Into<f64>, W: ColumnWriter<F>> ColumnWriter<F> for NoneOnNan<W> {
	#[inline]
	fn push(&mut self, value: &F) -> Result<(), SdkError> {
		if (*value).into().is_nan() {
			self.0.push_none()
		} else {
			self.0.push(value)
		}
	}

	#[inline]
	fn push_none(&mut self) -> Result<(), SdkError> {
		self.0.push_none()
	}
}

pub(crate) fn column_mismatch(col: usize, kind: ValueKind, cell: &str) -> SdkError {
	SdkError::InvalidInput(format!("column {col} is {kind:?}, cannot push {cell}"))
}

pub(crate) fn passed_column(col: usize) -> SdkError {
	SdkError::InvalidInput(format!("column {col} was passed through and takes no other write"))
}

pub(crate) fn pass_kind(col: usize, declared: ValueKind, input: &impl ColumnsView, name: &str) -> Result<(), SdkError> {
	match input.kind_of(name)? {
		Some(source)
			if source != declared
				&& source != ValueKind::None && !(declared == ValueKind::Utf8
				&& source == ValueKind::DictionaryId) =>
		{
			Err(SdkError::InvalidInput(format!(
				"column {col} is {declared:?}, cannot pass through a {source:?} column"
			)))
		}
		_ => Ok(()),
	}
}

pub(crate) fn pass_after_push(col: usize) -> SdkError {
	SdkError::InvalidInput(format!("column {col} already holds pushed cells, so it cannot be passed through"))
}

pub(crate) fn unsupported_column(kind: ValueKind) -> SdkError {
	SdkError::NotImplemented(format!("a row sink does not support column type {kind:?}"))
}

pub(crate) fn column_type(kind: ValueKind) -> Result<ValueType, SdkError> {
	if !matches!(
		kind,
		ValueKind::Bool
			| ValueKind::Uint8 | ValueKind::Uint16
			| ValueKind::Uint32 | ValueKind::Uint64
			| ValueKind::Uint128 | ValueKind::Int8
			| ValueKind::Int16 | ValueKind::Int32
			| ValueKind::Int64 | ValueKind::Int128
			| ValueKind::Float32 | ValueKind::Float64
			| ValueKind::Date | ValueKind::DateTime
			| ValueKind::Time | ValueKind::Duration
			| ValueKind::Utf8 | ValueKind::Blob
			| ValueKind::Decimal
	) {
		return Err(unsupported_column(kind));
	}
	TypeTag::new(kind, false).to_type().map_err(|err| SdkError::Other(err.to_string()))
}

pub fn emitted_types(
	columns: &[(&str, ValueKind, bool)],
	declared: &[OperatorColumn],
) -> Result<Vec<ValueType>, SdkError> {
	columns.iter()
		.enumerate()
		.map(|(col, (name, kind, _))| match kind {
			ValueKind::DictionaryId => declared_entry_id_type(declared, col, name),
			kind => column_type(*kind),
		})
		.collect()
}

fn declared_entry_id_type(declared: &[OperatorColumn], col: usize, name: &str) -> Result<ValueType, SdkError> {
	match declared.get(col) {
		Some(column) if column.name == name => match column.type_constraint.get_type() {
			value_type @ ValueType::DictionaryId(_) => Ok(value_type),
			other => Err(SdkError::InvalidInput(format!(
				"column {name} emits dictionary ids but declares {other:?}"
			))),
		},
		_ => Err(SdkError::InvalidInput(format!(
			"column {name} emits dictionary ids but has no declared output column at position {col}"
		))),
	}
}

#[cfg(test)]
mod tests;
