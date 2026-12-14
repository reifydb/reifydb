// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_extension::block_encoding::{
	BlockEncoding, BlockField, error::BlockEncodingError, registry::BlockEncodings,
};
use reifydb_store_column::{
	block::{BlockData, BlockEncodingHeader, ColumnChunks},
	error::StoreColumnError,
	native::{dtype_of, with_nullable},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{system_columns::SystemColumn, value_type::ValueType},
};
use vortex_array::{ArrayRef, IntoArray, arrays::ChunkedArray};

type SystemEntry = ((String, ValueType, bool), ColumnChunks);

pub struct BlockDecoder {
	encodings: BlockEncodings,
}

impl BlockDecoder {
	pub fn new(encodings: BlockEncodings) -> Self {
		Self {
			encodings,
		}
	}

	pub fn decode(&self, data: BlockData) -> Result<BlockData, ValueError> {
		let Some(header) = data.block_encoding.clone() else {
			return Ok(data);
		};
		let encoding = self.resolve_encoding(&header)?;
		let rows = data.len();
		let (stored, system) = split_stored(&data)?;
		let user_fields = list_user_fields(&header);
		let config = deserialize_encoding_config(&header.name, &header.config)?;
		let bound = encoding.bind(&user_fields, &config)?;
		let user = bound.decode(header.version, stored)?;
		refuse_row_change(&header, rows, &user)?;
		refuse_field_change(&header, &user_fields, &user)?;
		let block = assemble_block(header, user, system);
		Ok(block)
	}

	fn resolve_encoding(&self, header: &BlockEncodingHeader) -> Result<Box<dyn BlockEncoding>, ValueError> {
		let encoding = self.encodings.get(&header.name).ok_or_else(|| BlockEncodingError::UnknownName {
			name: header.name.clone(),
			fragment: Fragment::None,
		})?;
		if header.version > encoding.version() {
			return Err(BlockEncodingError::NewerVersion {
				name: header.name.clone(),
				stored: header.version,
				supported: encoding.version(),
			}
			.into());
		}
		Ok(encoding)
	}
}

#[derive(Default)]
struct SplitColumns {
	stored: Vec<ArrayRef>,
	system: Vec<SystemEntry>,
}

impl SplitColumns {
	fn add(&mut self, entry: &(String, ValueType, bool), chunks: &ColumnChunks) -> Result<(), ValueError> {
		match SystemColumn::from_name(&entry.0) {
			Some(_) => self.add_system(entry, chunks),
			None => self.add_stored(entry, chunks)?,
		}
		Ok(())
	}

	fn add_system(&mut self, entry: &(String, ValueType, bool), chunks: &ColumnChunks) {
		self.system.push((entry.clone(), chunks.clone()));
	}

	fn add_stored(&mut self, entry: &(String, ValueType, bool), chunks: &ColumnChunks) -> Result<(), ValueError> {
		let array = join_parts(chunks, &entry.0)?;
		self.stored.push(array);
		Ok(())
	}
}

fn split_stored(data: &BlockData) -> Result<(Vec<ArrayRef>, Vec<SystemEntry>), ValueError> {
	let mut split = SplitColumns::default();
	for (entry, chunks) in data.schema.iter().zip(&data.columns) {
		split.add(entry, chunks)?;
	}
	Ok((split.stored, split.system))
}

fn list_user_fields(header: &BlockEncodingHeader) -> Vec<BlockField> {
	header.user
		.iter()
		.map(|c| BlockField {
			name: c.name.clone(),
			field_type: with_nullable(c.field_type.clone(), c.nullable),
			nullable: c.nullable,
		})
		.collect()
}

fn refuse_row_change(header: &BlockEncodingHeader, rows: usize, user: &[ArrayRef]) -> Result<(), ValueError> {
	if let Some(changed) = user.iter().find(|array| array.len() != rows) {
		return Err(BlockEncodingError::RowCountChanged {
			name: header.name.clone(),
			before: rows,
			after: changed.len(),
		}
		.into());
	}
	Ok(())
}

fn refuse_field_change(
	header: &BlockEncodingHeader,
	user_fields: &[BlockField],
	user: &[ArrayRef],
) -> Result<(), ValueError> {
	if !decoded_arrays_match(user_fields, user) {
		return Err(BlockEncodingError::DecodedFieldsDiffer {
			name: header.name.clone(),
		}
		.into());
	}
	Ok(())
}

fn assemble_block(header: BlockEncodingHeader, user: Vec<ArrayRef>, system: Vec<SystemEntry>) -> BlockData {
	let mut schema = Vec::with_capacity(header.user.len() + system.len());
	let mut columns = Vec::with_capacity(header.user.len() + system.len());
	for (column, array) in header.user.iter().zip(user) {
		columns.push(ColumnChunks::single(
			column.ty.clone(),
			column.nullable,
			column.field_type.clone(),
			array,
		));
		schema.push((column.name.clone(), column.ty.clone(), column.nullable));
	}
	for (entry, chunks) in system {
		schema.push(entry);
		columns.push(chunks);
	}
	BlockData::new(Arc::new(schema), columns)
}

fn decoded_arrays_match(fields: &[BlockField], arrays: &[ArrayRef]) -> bool {
	fields.len() == arrays.len()
		&& fields.iter().zip(arrays).all(|(field, array)| {
			array.dtype().eq_ignore_nullability(&dtype_of(&field.field_type, field.nullable))
		})
}

fn join_parts(column: &ColumnChunks, name: &str) -> Result<ArrayRef, ValueError> {
	match column.chunks.as_slice() {
		[single] => Ok(single.clone()),
		parts => {
			let dtype = parts.first().map(|part| part.dtype().clone()).ok_or_else(|| {
				StoreColumnError::PersistDeserialize {
					reason: format!("column '{name}' holds no chunks"),
				}
			})?;
			Ok(ChunkedArray::try_new(parts.iter().cloned(), dtype)
				.map_err(|error| StoreColumnError::Vortex {
					operation: "decode",
					reason: error.to_string(),
				})?
				.into_array())
		}
	}
}

#[cfg(test)]
pub(crate) mod tests;
