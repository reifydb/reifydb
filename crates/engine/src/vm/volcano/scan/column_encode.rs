// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::once, ops::Range, sync::Arc};

use reifydb_catalog_api::catalog::encoding::deserialize_encoding_config;
use reifydb_extension::block_encoding::{
	BlockEncoding, BlockField, BoundBlockEncoding, error::BlockEncodingError, registry::BlockEncodings,
	select_stored,
};
use reifydb_model::interface::catalog::series::{Series, SeriesEncoding};
use reifydb_store_column::{
	block::{BlockData, BlockEncodingHeader, BlockUserColumn, chunk_ranges},
	compress::Compressor,
	error::StoreColumnError,
	native::{NativeColumn, column_values, dtype_of, nullable, with_nullable},
};
use reifydb_value::{error::ValueError, fragment::Fragment, reifydb_assertions, value::system_columns::SystemColumn};
use vortex_array::{ArrayRef, IntoArray, arrays::ChunkedArray};
use vortex_session::VortexSession;

pub fn compress_columns(columns: Vec<NativeColumn>, compressor: &Compressor) -> Result<BlockData, ValueError> {
	let mut schema = Vec::with_capacity(columns.len());
	let mut chunked = Vec::with_capacity(columns.len());
	for column in columns {
		let chunks = compressor.compress(column.ty.clone(), column.field_type, column.array)?;
		schema.push((column.name, column.ty, chunks.nullable));
		chunked.push(chunks);
	}
	Ok(BlockData::new(Arc::new(schema), chunked))
}

pub fn encode_series_block(
	columns: Vec<NativeColumn>,
	series: &Series,
	encoding: &SeriesEncoding,
	encodings: &BlockEncodings,
	compressor: &Compressor,
) -> Result<BlockData, ValueError> {
	let session = compressor.session();
	let encoder = SeriesEncoder {
		series,
		encoding,
		session,
	};
	let (system, user) = split_system(columns);
	let given = encoder.read_user(&user)?;
	let block_encoding = encoder.resolve_encoding(encodings)?;
	let stored = encoder.encode(block_encoding, &given)?;
	let header = encoder.describe(stored.version, &user, &given);
	let columns = merge_columns(stored, system);
	let block = compress_columns(columns, compressor)?;
	let header = Some(header);
	let block = block.with_block_encoding(header);
	Ok(block)
}

struct SeriesEncoder<'a> {
	series: &'a Series,
	encoding: &'a SeriesEncoding,
	session: &'a VortexSession,
}

struct UserBlock {
	rows: usize,
	fields: Vec<BlockField>,
	arrays: Vec<ArrayRef>,
}

struct StoredBlock {
	version: u32,
	fields: Vec<BlockField>,
	arrays: Vec<ArrayRef>,
}

impl SeriesEncoder<'_> {
	fn read_user(&self, user: &[NativeColumn]) -> Result<UserBlock, ValueError> {
		let expected = self.list_expected_fields();
		let mut given = UserBlock::read(user);
		given.adopt_names(&expected);
		self.refuse_difference(&given, &expected)?;
		Ok(given)
	}

	fn list_expected_fields(&self) -> Vec<BlockField> {
		self.series
			.encoding_user_fields()
			.into_iter()
			.map(|(name, field_type)| BlockField {
				name,
				nullable: nullable(&field_type),
				field_type,
			})
			.collect()
	}

	fn refuse_difference(&self, given: &UserBlock, expected: &[BlockField]) -> Result<(), ValueError> {
		if given.fields != expected {
			return Err(BlockEncodingError::UserFieldsDiffer {
				name: self.encoding.name.clone(),
				series: self.series.name.clone(),
			}
			.into());
		}
		Ok(())
	}

	fn resolve_encoding(&self, encodings: &BlockEncodings) -> Result<Box<dyn BlockEncoding>, ValueError> {
		let encoding = encodings.get(&self.encoding.name).ok_or_else(|| BlockEncodingError::UnknownName {
			name: self.encoding.name.clone(),
			fragment: Fragment::None,
		})?;
		Ok(encoding)
	}

	fn encode(&self, block_encoding: Box<dyn BlockEncoding>, given: &UserBlock) -> Result<StoredBlock, ValueError> {
		let config = deserialize_encoding_config(&self.encoding.name, &self.encoding.config)?;
		let bound = block_encoding.bind(&given.fields, &config)?;
		let fields = bound.stored_fields();
		let mut parts: Vec<Vec<ArrayRef>> = vec![Vec::new(); fields.len()];
		for rows in chunk_ranges(given.rows) {
			let chunk = given.slice(rows)?;
			let stored = self.encode_chunk(&*block_encoding, &*bound, &chunk)?;
			for (part, array) in parts.iter_mut().zip(stored.arrays) {
				part.push(array);
			}
		}
		let arrays = fields
			.iter()
			.zip(parts)
			.map(|(field, part)| join_chunks(field, part))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(StoredBlock {
			version: block_encoding.version(),
			fields,
			arrays,
		})
	}

	fn encode_chunk(
		&self,
		block_encoding: &dyn BlockEncoding,
		bound: &dyn BoundBlockEncoding,
		given: &UserBlock,
	) -> Result<StoredBlock, ValueError> {
		let fields = bound.stored_fields();
		let arrays = given.arrays.clone();
		let arrays = bound.encode(arrays)?;
		let version = block_encoding.version();
		let stored = StoredBlock {
			version,
			fields,
			arrays,
		};
		self.refuse_row_change(given, &stored)?;
		self.refuse_field_change(&stored)?;
		self.refuse_changed_columns(given, &stored)?;
		reifydb_assertions! {
			let name = self.encoding.name.as_str();
			let names: Vec<&str> = given.fields.iter().map(|field| field.name.as_str()).collect();
			let picked = select_stored(name, &stored.fields, &stored.arrays, &bound.needs(&names))?;
			let rows = given.arrays.first().map_or(0, |array| array.len());
			let decoded = bound.decode_range(block_encoding.version(), &names, picked, 0..rows)?;
			let lossless = decoded.len() == given.fields.len()
				&& given.fields.iter().zip(decoded).zip(&given.arrays).try_fold(true, |same, ((field, array), original)| {
					let restored = column_values(&array, &field.field_type, self.session)?;
					let written = column_values(original, &field.field_type, self.session)?;
					Ok::<bool, ValueError>(same && restored == written)
				})?;
			assert!(
				lossless,
				"block encoding '{name}' is lossy: decode(encode(chunk)) differs from the sealed chunk, so a column read would return rows that were never written"
			);
		}
		Ok(stored)
	}

	fn refuse_row_change(&self, given: &UserBlock, stored: &StoredBlock) -> Result<(), ValueError> {
		if let Some(changed) = stored.arrays.iter().find(|array| array.len() != given.rows) {
			return Err(BlockEncodingError::RowCountChanged {
				name: self.encoding.name.clone(),
				before: given.rows,
				after: changed.len(),
			}
			.into());
		}
		Ok(())
	}

	fn refuse_field_change(&self, stored: &StoredBlock) -> Result<(), ValueError> {
		if !stored_arrays_match(&stored.fields, &stored.arrays) {
			return Err(BlockEncodingError::StoredFieldsDiffer {
				name: self.encoding.name.clone(),
			}
			.into());
		}
		Ok(())
	}

	fn refuse_changed_columns(&self, given: &UserBlock, stored: &StoredBlock) -> Result<(), ValueError> {
		for column in once(self.series.key.column()).chain(self.series.tag.is_some().then_some("tag")) {
			let changed = || BlockEncodingError::PassThroughValuesChanged {
				name: self.encoding.name.clone(),
				column: column.to_string(),
			};
			let Some(user_index) = given.fields.iter().position(|field| field.name == column) else {
				return Err(changed().into());
			};
			let Some(index) = stored.fields.iter().position(|field| field.name == column) else {
				return Err(changed().into());
			};
			let written = column_values(
				&given.arrays[user_index],
				&given.fields[user_index].field_type,
				self.session,
			)?;
			let kept =
				column_values(&stored.arrays[index], &stored.fields[index].field_type, self.session)?;
			if kept != written {
				return Err(changed().into());
			}
		}
		Ok(())
	}

	fn describe(&self, version: u32, user: &[NativeColumn], given: &UserBlock) -> BlockEncodingHeader {
		let mut user_columns = Vec::with_capacity(user.len());
		for (column, field) in user.iter().zip(&given.fields) {
			user_columns.push(BlockUserColumn {
				name: column.name.clone(),
				ty: column.ty.clone(),
				nullable: field.nullable,
				field_type: field.field_type.clone(),
			});
		}
		BlockEncodingHeader {
			name: self.encoding.name.clone(),
			version,
			config: self.encoding.config.clone(),
			user: user_columns,
		}
	}
}

impl UserBlock {
	fn read(user: &[NativeColumn]) -> Self {
		Self {
			rows: user.first().map(|column| column.array.len()).unwrap_or(0),
			fields: user
				.iter()
				.map(|column| BlockField {
					name: column.name.clone(),
					field_type: column.field_type.clone(),
					nullable: nullable(&column.field_type),
				})
				.collect(),
			arrays: user.iter().map(|column| column.array.clone()).collect(),
		}
	}

	fn slice(&self, rows: Range<usize>) -> Result<Self, ValueError> {
		if rows.len() == self.rows {
			return Ok(Self {
				rows: self.rows,
				fields: self.fields.clone(),
				arrays: self.arrays.clone(),
			});
		}
		let arrays = self
			.arrays
			.iter()
			.map(|array| array.slice(rows.clone()).map_err(|error| vortex_failed(&error)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			rows: rows.len(),
			fields: self.fields.clone(),
			arrays,
		})
	}

	fn adopt_names(&mut self, expected: &[BlockField]) {
		if self.rows > 0 {
			return;
		}
		for (field, want) in self.fields.iter_mut().zip(expected) {
			if field.name == want.name {
				*field = want.clone();
			}
		}
	}
}

fn split_system(columns: Vec<NativeColumn>) -> (Vec<NativeColumn>, Vec<NativeColumn>) {
	columns.into_iter().partition(|column| SystemColumn::from_name(&column.name).is_some())
}

fn merge_columns(stored: StoredBlock, system: Vec<NativeColumn>) -> Vec<NativeColumn> {
	let mut merged = Vec::with_capacity(stored.arrays.len() + system.len());
	for (field, array) in stored.fields.iter().zip(stored.arrays) {
		let ty = field.field_type.value_type.clone();
		merged.push(NativeColumn {
			name: field.name.clone(),
			ty,
			field_type: with_nullable(field.field_type.clone(), field.nullable),
			array,
		});
	}
	merged.extend(system);
	merged
}

fn join_chunks(field: &BlockField, mut parts: Vec<ArrayRef>) -> Result<ArrayRef, ValueError> {
	if parts.len() == 1 {
		return Ok(parts.remove(0));
	}
	let dtype = dtype_of(&field.field_type, field.nullable);
	Ok(ChunkedArray::try_new(parts, dtype).map_err(|error| vortex_failed(&error))?.into_array())
}

fn vortex_failed(error: &impl ToString) -> ValueError {
	StoreColumnError::Vortex {
		operation: "encode",
		reason: error.to_string(),
	}
	.into()
}

fn stored_arrays_match(fields: &[BlockField], arrays: &[ArrayRef]) -> bool {
	fields.len() == arrays.len()
		&& fields
			.iter()
			.zip(arrays)
			.all(|(field, array)| array.dtype() == &dtype_of(&field.field_type, field.nullable))
}
