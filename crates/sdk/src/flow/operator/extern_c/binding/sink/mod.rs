// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod any_writer;

use core::ptr;

use reifydb_codec::tag::ValueKind;
use reifydb_value::value::{
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::{DictionaryEntryId, DictionaryId},
	duration::Duration,
	time::Time,
};

use crate::{
	common::extern_c::{
		binding::builder::{ColumnsBuilder, CommittedColumn},
		wire::status::EXTERN_C_OK,
	},
	error::SdkError,
	flow::operator::{
		column::{
			row::Row,
			sink::{
				ColumnWriter, NoneOnNan, RowSink, column_mismatch, decodes_on_pass, foreign_source,
				pass_after_bind, pass_after_push, pass_decoded, pass_kind, pass_source, passed_column,
				unbindable_column,
			},
		},
		extern_c::{binding::sink::any_writer::AnyWriter, wire::context::ExternCContextRaw},
		view::{ColumnsView, PassSource},
	},
};

pub struct ExternCRowSink<'a> {
	ctx: *mut ExternCContextRaw,
	writers: Vec<AnyWriter<'a>>,
	dictionaries: Vec<Option<DictionaryId>>,
	columns: &'static [(&'static str, ValueKind)],
	row_capacity: usize,
}

impl<'a> ExternCRowSink<'a> {
	pub(crate) fn new<R: Row>(
		builder: &mut ColumnsBuilder<'a>,
		ctx: *mut ExternCContextRaw,
		row_capacity: usize,
	) -> Result<Self, SdkError> {
		let mut writers = Vec::with_capacity(R::COLUMNS.len());
		let var_count =
			R::COLUMNS.iter().filter(|(_, t)| matches!(t, ValueKind::Utf8 | ValueKind::Blob)).count();
		let var_bytes_per = if var_count > 0 {
			(R::AVG_VAR_BYTES * row_capacity).div_ceil(var_count.max(1))
		} else {
			0
		};
		for (_, type_code) in R::COLUMNS {
			writers.push(AnyWriter::new(builder, *type_code, row_capacity, var_bytes_per)?);
		}
		Ok(Self {
			ctx,
			dictionaries: vec![None; writers.len()],
			writers,
			columns: R::COLUMNS,
			row_capacity,
		})
	}

	#[inline]
	pub fn capacity(&self) -> usize {
		self.row_capacity
	}

	pub(crate) fn names(&self) -> impl ExactSizeIterator<Item = &'static str> + Clone + use<> {
		self.columns.iter().map(|(name, _)| *name)
	}

	pub(crate) fn finish_all(self) -> Result<Vec<CommittedColumn>, SdkError> {
		let mut out = Vec::with_capacity(self.writers.len());
		for (w, dictionary) in self.writers.into_iter().zip(self.dictionaries) {
			let committed = w.finish()?;
			if let Some(dictionary) = dictionary {
				// SAFETY: the host keeps the ExternCContextRaw behind `self.ctx` valid for the whole
				// guest call, and `committed` holds the live handle the host committed for this
				// column.
				let code = unsafe {
					((*self.ctx).callbacks.builder_bind_dictionary)(
						committed.handle(),
						dictionary.0,
					)
				};
				if code != EXTERN_C_OK {
					return Err(SdkError::Other(format!(
						"host_builder_bind_dictionary failed with code {code}"
					)));
				}
			}
			out.push(committed);
		}
		Ok(out)
	}
}

impl ExternCRowSink<'_> {
	#[inline]
	fn open(&self, col: usize) -> Result<(), SdkError> {
		match self.writers[col] {
			AnyWriter::Passed(_) => Err(passed_column(col)),
			_ => Ok(()),
		}
	}

	fn pass_nones(&mut self, col: usize, mask: &[bool]) -> Result<(), SdkError> {
		for _ in mask.iter().filter(|&&keep| keep) {
			self.push_none(col)?;
		}
		let committed = self.writers.remove(col).finish()?;
		self.writers.insert(col, AnyWriter::Passed(committed));
		Ok(())
	}
}

impl RowSink for ExternCRowSink<'_> {
	#[inline]
	fn u8_column(&mut self, col: usize) -> Result<impl ColumnWriter<u8> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::U8(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "u8")),
		}
	}

	#[inline]
	fn u16_column(&mut self, col: usize) -> Result<impl ColumnWriter<u16> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::U16(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "u16")),
		}
	}

	#[inline]
	fn u32_column(&mut self, col: usize) -> Result<impl ColumnWriter<u32> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::U32(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "u32")),
		}
	}

	#[inline]
	fn u64_column(&mut self, col: usize) -> Result<impl ColumnWriter<u64> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::U64(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "u64")),
		}
	}

	#[inline]
	fn u128_column(&mut self, col: usize) -> Result<impl ColumnWriter<u128> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::U128(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "u128")),
		}
	}

	#[inline]
	fn i8_column(&mut self, col: usize) -> Result<impl ColumnWriter<i8> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::I8(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "i8")),
		}
	}

	#[inline]
	fn i16_column(&mut self, col: usize) -> Result<impl ColumnWriter<i16> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::I16(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "i16")),
		}
	}

	#[inline]
	fn i32_column(&mut self, col: usize) -> Result<impl ColumnWriter<i32> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::I32(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "i32")),
		}
	}

	#[inline]
	fn i64_column(&mut self, col: usize) -> Result<impl ColumnWriter<i64> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::I64(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "i64")),
		}
	}

	#[inline]
	fn i128_column(&mut self, col: usize) -> Result<impl ColumnWriter<i128> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::I128(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "i128")),
		}
	}

	#[inline]
	fn f32_column(&mut self, col: usize) -> Result<impl ColumnWriter<f32> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::F32(w) => Ok(NoneOnNan(w)),
			_ => Err(column_mismatch(col, self.columns[col].1, "f32")),
		}
	}

	#[inline]
	fn f64_column(&mut self, col: usize) -> Result<impl ColumnWriter<f64> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::F64(w) => Ok(NoneOnNan(w)),
			_ => Err(column_mismatch(col, self.columns[col].1, "f64")),
		}
	}

	#[inline]
	fn date_column(&mut self, col: usize) -> Result<impl ColumnWriter<Date> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Date(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "date")),
		}
	}

	#[inline]
	fn datetime_column(&mut self, col: usize) -> Result<impl ColumnWriter<DateTime> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::DateTime(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "datetime")),
		}
	}

	#[inline]
	fn time_column(&mut self, col: usize) -> Result<impl ColumnWriter<Time> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Time(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "time")),
		}
	}

	#[inline]
	fn duration_column(&mut self, col: usize) -> Result<impl ColumnWriter<Duration> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Duration(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "duration")),
		}
	}

	#[inline]
	fn bool_column(&mut self, col: usize) -> Result<impl ColumnWriter<bool> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Bool(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "bool")),
		}
	}

	#[inline]
	fn utf8_column(&mut self, col: usize) -> Result<impl ColumnWriter<str> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Utf8(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "utf8")),
		}
	}

	#[inline]
	fn blob_column(&mut self, col: usize) -> Result<impl ColumnWriter<[u8]> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Blob(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "blob")),
		}
	}

	#[inline]
	fn decimal_column(&mut self, col: usize) -> Result<impl ColumnWriter<Decimal> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::Decimal(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "decimal")),
		}
	}

	#[inline]
	fn bind_dictionary(&mut self, col: usize, dictionary: DictionaryId) -> Result<(), SdkError> {
		self.open(col)?;
		let declared = self.columns[col].1;
		if declared != ValueKind::DictionaryId {
			return Err(unbindable_column(col, declared));
		}
		self.dictionaries[col] = Some(dictionary);
		Ok(())
	}

	fn dictionary_id_column(&mut self, col: usize) -> Result<impl ColumnWriter<DictionaryEntryId> + '_, SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::DictionaryId(w) => Ok(w),
			_ => Err(column_mismatch(col, self.columns[col].1, "dictionary id")),
		}
	}

	#[inline]
	fn push_none(&mut self, col: usize) -> Result<(), SdkError> {
		self.open(col)?;
		match &mut self.writers[col] {
			AnyWriter::U8(w) => w.push_none(),
			AnyWriter::U16(w) => w.push_none(),
			AnyWriter::U32(w) => w.push_none(),
			AnyWriter::U64(w) => w.push_none(),
			AnyWriter::U128(w) => w.push_none(),
			AnyWriter::I8(w) => w.push_none(),
			AnyWriter::I16(w) => w.push_none(),
			AnyWriter::I32(w) => w.push_none(),
			AnyWriter::I64(w) => w.push_none(),
			AnyWriter::I128(w) => w.push_none(),
			AnyWriter::F32(w) => w.push_none(),
			AnyWriter::F64(w) => w.push_none(),
			AnyWriter::Date(w) => w.push_none(),
			AnyWriter::DateTime(w) => w.push_none(),
			AnyWriter::Time(w) => w.push_none(),
			AnyWriter::Duration(w) => w.push_none(),
			AnyWriter::Bool(w) => w.push_none(),
			AnyWriter::Utf8(w) => w.push_none(),
			AnyWriter::Blob(w) => w.push_none(),
			AnyWriter::Decimal(w) => w.push_none(),
			AnyWriter::DictionaryId(w) => w.push_none(),
			AnyWriter::Passed(_) => Err(passed_column(col)),
		}
	}

	fn pass_through(
		&mut self,
		col: usize,
		input: &impl ColumnsView,
		name: &str,
		mask: &[bool],
	) -> Result<(), SdkError> {
		self.open(col)?;
		if self.writers[col].len() != 0 {
			return Err(pass_after_push(col));
		}
		if self.dictionaries[col].is_some() {
			return Err(pass_after_bind(col));
		}
		let PassSource::ExternC(wire) = pass_source(input, name, mask)? else {
			return Err(foreign_source(col));
		};
		if decodes_on_pass(self.columns[col].1, wire.type_code) {
			return pass_decoded(self, col, input, name, mask);
		}
		pass_kind(col, self.columns[col].1, wire.type_code)?;
		if wire.type_code == ValueKind::None {
			return self.pass_nones(col, mask);
		}
		let mut handle = ptr::null_mut();
		// SAFETY: the host keeps the ExternCContextRaw behind `self.ctx` valid for the whole guest call;
		// `wire` borrows the live input, `mask` is `mask.len()` bytes of 0 / 1 (a bool is one byte), and
		// `handle` is a live out slot the host writes before returning.
		let code = unsafe {
			((*self.ctx).callbacks.pass_through)(
				self.ctx,
				wire,
				mask.as_ptr().cast::<u8>(),
				mask.len(),
				&mut handle,
			)
		};
		if code != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host pass_through failed with code {code}")));
		}
		let rows = mask.iter().filter(|&&keep| keep).count();
		self.writers[col] = AnyWriter::Passed(CommittedColumn::passed(handle, rows));
		Ok(())
	}
}
