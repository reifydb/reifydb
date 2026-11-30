// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, mem, mem::size_of, ptr};

use arrow_array::{Array, GenericByteArray, RecordBatch, types::ByteArrayType};
use arrow_buffer::{BooleanBuffer, i256};
use reifydb_codec::extern_c::cells::{encode_any_cell, encode_dictionary_id_cell};
use reifydb_value::{
	error::ValueError,
	util::bitmap::packed_bytes,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::{
			any_array,
			decimal_array::DecimalView,
			dictionary_array,
			temporal_array::{dates, datetimes, durations, times},
			uuid_array::{identity_ids, uuid4s, uuid7s},
			varlen_array::compact_parts,
			wide_int_array::wides,
		},
		date::Date,
		datetime::DateTime,
		dictionary::DictionaryEntryId,
		duration::Duration,
		identity::IdentityId,
		system_columns::{SystemColumn, row_numbers, row_times, system_column, user_columns},
		time::Time,
		uuid::{Uuid4, Uuid7},
	},
};
use tracing::instrument;

use super::util::column_data_to_type_code;
use crate::{
	common::{
		extern_c::wire::{
			buffer::ExternCBuffer,
			columns::{ExternCColumn, ExternCColumnData, ExternCColumns},
		},
		family::column_params,
	},
	flow::operator::extern_c::binding::arena::Arena,
};

impl Arena {
	#[instrument(name = "flow::marshal::columns", level = "trace", skip_all, fields(row_count = batch.num_rows(), column_count = user_columns(batch).count()))]
	pub fn marshal_columns(&mut self, batch: &RecordBatch) -> Result<ExternCColumns, ValueError> {
		let row_count = batch.num_rows();
		let views = user_columns(batch)
			.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let column_count = views.len();

		if row_count == 0 && column_count == 0 {
			return Ok(ExternCColumns::empty());
		}

		let row_numbers = row_numbers(batch)?;
		let row_numbers_ptr = if !row_numbers.is_empty() {
			row_numbers.as_ptr() as *const u64
		} else {
			ptr::null()
		};

		let times = row_times(batch)?;
		let time_ptr = if !times.is_empty() {
			times.values().as_ptr() as *const i64
		} else {
			ptr::null()
		};
		let time_defined =
			match system_column(batch, SystemColumn::Time).and_then(|array| array.logical_nulls()) {
				Some(nulls) if !times.is_empty() && nulls.null_count() > 0 => {
					self.marshal_bitvec(nulls.inner())
				}
				_ => ExternCBuffer::empty(),
			};

		let columns_size = column_count * size_of::<ExternCColumn>();
		let columns_ptr = self.alloc(columns_size) as *mut ExternCColumn;

		if !columns_ptr.is_null() {
			// SAFETY: `columns_ptr` is non-null here and the arena reserved
			// `column_count * size_of::<ExternCColumn>()` bytes at alignment 8, so every `add(i)` with
			// `i < column_count` is in bounds; ExternCColumn is Copy, so the stores drop nothing.
			unsafe {
				for (i, view) in views.iter().enumerate() {
					let marshalled = self.marshal_column_ref(view.field.name(), view);
					*columns_ptr.add(i) = marshalled;
				}
			}
		}

		Ok(ExternCColumns {
			row_count,
			column_count,
			row_numbers: row_numbers_ptr,
			columns: columns_ptr as *const ExternCColumn,
			time: time_ptr,
			time_defined,
		})
	}
}

impl Arena {
	#[instrument(name = "flow::marshal::column", level = "trace", skip_all, fields(name = name))]
	pub(super) fn marshal_column_ref(&mut self, name: &str, view: &ColumnView<'_>) -> ExternCColumn {
		let name_bytes = name.as_bytes();
		let name_buf = ExternCBuffer {
			ptr: name_bytes.as_ptr(),
			len: name_bytes.len(),
			cap: 0,
		};

		let data = self.marshal_column_data(view);

		ExternCColumn {
			name: name_buf,
			data,
		}
	}

	pub(super) fn marshal_column_data(&mut self, view: &ColumnView<'_>) -> ExternCColumnData {
		let row_count = view.len();
		let (precision, scale) = column_params(view);
		let dictionary_id = match &view.data {
			ViewData::DictionaryId {
				dictionary_id: Some(dictionary),
				..
			} => dictionary.0,
			_ => 0,
		};

		if row_count == 0 {
			return ExternCColumnData {
				type_code: column_data_to_type_code(view),
				precision,
				scale,
				row_count: 0,
				data: ExternCBuffer::empty(),
				defined_bitvec: ExternCBuffer::empty(),
				offsets: ExternCBuffer::empty(),
				dictionary_id,
			};
		}

		let type_code = column_data_to_type_code(view);

		let defined_bitvec = match view.logical_nulls() {
			Some(nulls) => self.marshal_bitvec(nulls.inner()),
			None if view.is_nullable() => self.marshal_bitvec(&BooleanBuffer::new_set(row_count)),
			None => ExternCBuffer::empty(),
		};

		let (data_buffer, offsets_buffer) = self.marshal_column_data_bytes(view);

		ExternCColumnData {
			type_code,
			precision,
			scale,
			row_count,
			data: data_buffer,
			defined_bitvec,
			offsets: offsets_buffer,
			dictionary_id,
		}
	}
}

impl Arena {
	pub(super) fn marshal_column_data_bytes(&mut self, view: &ColumnView<'_>) -> (ExternCBuffer, ExternCBuffer) {
		match &view.data {
			ViewData::Any {
				..
			}
			| ViewData::DictionaryId {
				..
			} => self.marshal_column_data_serialize(view),
			ViewData::None {
				..
			} => (ExternCBuffer::empty(), ExternCBuffer::empty()),
			_ => self.marshal_column_data_zerocopy(view),
		}
	}

	#[instrument(name = "flow::marshal::data::zerocopy", level = "trace", skip_all, fields(type_code = ?column_data_to_type_code(view), row_count = view.len()))]
	#[inline]
	pub(super) fn marshal_column_data_zerocopy(&mut self, view: &ColumnView<'_>) -> (ExternCBuffer, ExternCBuffer) {
		match &view.data {
			ViewData::Bool(container) => {
				(self.marshal_packed_bits(container.values()), ExternCBuffer::empty())
			}

			ViewData::Float4(container) => self.marshal_numeric_slice::<f32>(container.values()),
			ViewData::Float8(container) => self.marshal_numeric_slice::<f64>(container.values()),
			ViewData::Int1(container) => self.marshal_numeric_slice::<i8>(container.values()),
			ViewData::Int2(container) => self.marshal_numeric_slice::<i16>(container.values()),
			ViewData::Int4(container) => self.marshal_numeric_slice::<i32>(container.values()),
			ViewData::Int8(container) => self.marshal_numeric_slice::<i64>(container.values()),
			ViewData::Int16(container) => self.marshal_copied(&wides::<i128>(container)),
			ViewData::Uint1(container) => self.marshal_numeric_slice::<u8>(container.values()),
			ViewData::Uint2(container) => self.marshal_numeric_slice::<u16>(container.values()),
			ViewData::Uint4(container) => self.marshal_numeric_slice::<u32>(container.values()),
			ViewData::Uint8(container) => self.marshal_numeric_slice::<u64>(container.values()),
			ViewData::Uint16(container) => self.marshal_copied(&wides::<u128>(container)),
			ViewData::Decimal(array) => self.marshal_unscaled(array),

			ViewData::Date(container) => self.marshal_numeric_slice::<Date>(dates(container)),
			ViewData::DateTime(container) => self.marshal_numeric_slice::<DateTime>(datetimes(container)),
			ViewData::Time(container) => self.marshal_numeric_slice::<Time>(times(container)),
			ViewData::Duration(container) => self.marshal_numeric_slice::<Duration>(durations(container)),

			ViewData::IdentityId(container) => {
				self.marshal_numeric_slice::<IdentityId>(identity_ids(container))
			}
			ViewData::Uuid4(container) => self.marshal_numeric_slice::<Uuid4>(uuid4s(container)),
			ViewData::Uuid7(container) => self.marshal_numeric_slice::<Uuid7>(uuid7s(container)),

			ViewData::Utf8 {
				container,
				..
			} => self.marshal_varlen(*container),
			ViewData::Blob {
				container,
				..
			} => self.marshal_varlen(*container),

			_ => unreachable!(
				"marshal_column_data_zerocopy received a non-zerocopy {} column",
				view.get_type()
			),
		}
	}

	#[instrument(name = "flow::marshal::data::serialize", level = "trace", skip_all, fields(type_code = ?column_data_to_type_code(view), row_count = view.len()))]
	#[inline]
	pub(super) fn marshal_column_data_serialize(
		&mut self,
		view: &ColumnView<'_>,
	) -> (ExternCBuffer, ExternCBuffer) {
		match &view.data {
			ViewData::Any {
				container,
				..
			} => {
				let values: Vec<Value> = any_array::values(container);
				self.marshal_encoded_cells(values.len(), |i, buf| {
					encode_any_cell(&values[i], buf).expect("unsupported value in any column cell");
				})
			}

			ViewData::DictionaryId {
				container,
				..
			} => {
				let values: Vec<DictionaryEntryId> = dictionary_array::iter(container).collect();
				self.marshal_encoded_cells(values.len(), |i, buf| {
					encode_dictionary_id_cell(&values[i], buf)
				})
			}

			_ => unreachable!("marshal_column_data_serialize received non-serialize column type"),
		}
	}

	fn marshal_encoded_cells(
		&mut self,
		count: usize,
		mut write: impl FnMut(usize, &mut Vec<u8>),
	) -> (ExternCBuffer, ExternCBuffer) {
		let mut offsets: Vec<u64> = Vec::with_capacity(count + 1);
		let mut data: Vec<u8> = Vec::new();
		offsets.push(0);
		for i in 0..count {
			write(i, &mut data);
			offsets.push(data.len() as u64);
		}
		self.marshal_with_offsets(&data, &offsets)
	}

	pub(super) fn marshal_numeric_slice<T: Copy>(&mut self, slice: &[T]) -> (ExternCBuffer, ExternCBuffer) {
		let byte_len = mem::size_of_val(slice);
		if byte_len == 0 {
			return (ExternCBuffer::empty(), ExternCBuffer::empty());
		}

		(
			ExternCBuffer {
				ptr: slice.as_ptr() as *const u8,
				len: byte_len,
				cap: 0,
			},
			ExternCBuffer::empty(),
		)
	}

	fn marshal_unscaled(&mut self, array: &DecimalView<'_>) -> (ExternCBuffer, ExternCBuffer) {
		match array {
			DecimalView::Decimal128(array) => self.marshal_numeric_slice::<i128>(array.values()),
			DecimalView::Decimal256(array) => self.marshal_numeric_slice::<i256>(array.values()),
		}
	}

	fn marshal_copied<T: Copy>(&mut self, values: &[T]) -> (ExternCBuffer, ExternCBuffer) {
		let byte_len = mem::size_of_val(values);
		if byte_len == 0 {
			return (ExternCBuffer::empty(), ExternCBuffer::empty());
		}
		let ptr = self.alloc_aligned(byte_len, mem::align_of::<T>());
		// SAFETY: `ptr` is a fresh non-null arena block of `byte_len == values.len() * size_of::<T>()` writable
		// bytes at `align_of::<T>()`, so it holds exactly `values.len()` aligned T and cannot overlap `values`.
		unsafe {
			ptr::copy_nonoverlapping(values.as_ptr(), ptr as *mut T, values.len());
		}
		(
			ExternCBuffer {
				ptr,
				len: byte_len,
				cap: byte_len,
			},
			ExternCBuffer::empty(),
		)
	}

	fn marshal_varlen<T>(&mut self, array: &GenericByteArray<T>) -> (ExternCBuffer, ExternCBuffer)
	where
		T: ByteArrayType<Offset = i64>,
	{
		let (data, offsets) = compact_parts(array);
		let offsets_byte_len = mem::size_of_val(offsets.as_ref());
		let offsets_buffer = match offsets {
			Cow::Borrowed(offsets) => ExternCBuffer {
				ptr: offsets.as_ptr() as *const u8,
				len: offsets_byte_len,
				cap: 0,
			},
			Cow::Owned(offsets) => {
				let offsets: Vec<u64> = offsets.into_iter().map(|offset| offset as u64).collect();
				ExternCBuffer {
					ptr: self.copy_offsets(&offsets) as *const u8,
					len: offsets_byte_len,
					cap: offsets_byte_len,
				}
			}
		};
		(
			ExternCBuffer {
				ptr: data.as_ptr(),
				len: data.len(),
				cap: 0,
			},
			offsets_buffer,
		)
	}

	fn marshal_packed_bits(&mut self, bits: &BooleanBuffer) -> ExternCBuffer {
		match packed_bytes(bits) {
			Cow::Borrowed(bytes) => ExternCBuffer {
				ptr: bytes.as_ptr(),
				len: bytes.len(),
				cap: 0,
			},
			Cow::Owned(bytes) => ExternCBuffer {
				ptr: self.copy_bytes(&bytes),
				len: bytes.len(),
				cap: bytes.len(),
			},
		}
	}

	fn copy_offsets(&mut self, offsets: &[u64]) -> *mut u64 {
		let offsets_ptr = self.alloc(mem::size_of_val(offsets)) as *mut u64;
		if !offsets_ptr.is_null() {
			// SAFETY: `offsets_ptr` is a non-null 8-aligned arena block of exactly `offsets.len()` u64 that
			// cannot overlap `offsets`.
			unsafe {
				ptr::copy_nonoverlapping(offsets.as_ptr(), offsets_ptr, offsets.len());
			}
		}
		offsets_ptr
	}

	pub(super) fn marshal_with_offsets(&mut self, data: &[u8], offsets: &[u64]) -> (ExternCBuffer, ExternCBuffer) {
		let data_ptr = self.copy_bytes(data);
		let offsets_byte_len = mem::size_of_val(offsets);
		let offsets_ptr = self.copy_offsets(offsets);

		(
			ExternCBuffer {
				ptr: data_ptr,
				len: data.len(),
				cap: data.len(),
			},
			ExternCBuffer {
				ptr: offsets_ptr as *const u8,
				len: offsets_byte_len,
				cap: offsets_byte_len,
			},
		)
	}

	#[instrument(name = "flow::marshal::bitvec", level = "trace", skip_all, fields(len = bitvec.len()))]
	pub(super) fn marshal_bitvec(&mut self, bitvec: &BooleanBuffer) -> ExternCBuffer {
		let packed = packed_bytes(bitvec);
		ExternCBuffer {
			ptr: self.copy_bytes(&packed),
			len: packed.len(),
			cap: packed.len(),
		}
	}
}

#[cfg(test)]
mod tests;
