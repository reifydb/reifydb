// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_extension::block_encoding::{
	BlockEncoding, BlockField, Lookback, error::BlockEncodingError, registry::BlockEncodings, select_stored,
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

#[derive(Clone)]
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
		let rows = data.len();
		self.decode_window(data, 0..rows)
	}

	pub fn decode_window(&self, data: BlockData, emit: Range<usize>) -> Result<BlockData, ValueError> {
		let Some(header) = data.block_encoding.clone() else {
			return slice_block(data, emit);
		};
		let encoding = self.resolve_encoding(&header)?;
		let (stored, system) = split_stored(&data)?;
		let user_fields = list_user_fields(&header);
		let config = deserialize_encoding_config(&header.name, &header.config)?;
		let bound = encoding.bind(&user_fields, &config)?;
		let names: Vec<&str> = user_fields.iter().map(|field| field.name.as_str()).collect();
		let picked = select_stored(&header.name, &bound.stored_fields(), &stored, &bound.needs(&names))?;
		let user = bound.decode_range(header.version, &names, picked, emit.clone())?;
		refuse_row_change(&header, emit.len(), &user)?;
		refuse_field_change(&header, &user_fields, &user)?;
		let system = system
			.into_iter()
			.map(|(entry, chunks)| Ok((entry, slice_chunks(&chunks, emit.clone())?)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(assemble_block(header, user, system))
	}

	pub fn lookback(&self, header: Option<&BlockEncodingHeader>) -> Result<Lookback, ValueError> {
		let Some(header) = header else {
			return Ok(Lookback::Rows(0));
		};
		let encoding = self.resolve_encoding(header)?;
		let config = deserialize_encoding_config(&header.name, &header.config)?;
		Ok(encoding.bind(&list_user_fields(header), &config)?.lookback())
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
			None => self.add_stored(chunks)?,
		}
		Ok(())
	}

	fn add_system(&mut self, entry: &(String, ValueType, bool), chunks: &ColumnChunks) {
		self.system.push((entry.clone(), chunks.clone()));
	}

	fn add_stored(&mut self, chunks: &ColumnChunks) -> Result<(), ValueError> {
		let array = join_parts(chunks)?;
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

fn slice_block(data: BlockData, emit: Range<usize>) -> Result<BlockData, ValueError> {
	if emit.start == 0 && emit.end == data.len() {
		return Ok(data);
	}
	let columns =
		data.columns.iter().map(|column| slice_chunks(column, emit.clone())).collect::<Result<Vec<_>, _>>()?;
	Ok(BlockData::new(data.schema.clone(), columns).with_block_encoding(data.block_encoding.clone()))
}

fn slice_chunks(column: &ColumnChunks, emit: Range<usize>) -> Result<ColumnChunks, ValueError> {
	let mut parts = Vec::new();
	for (index, start, end) in column.iter_range_chunks(emit.start, emit.end) {
		parts.push(column.chunks[index].slice(start..end).map_err(|error| StoreColumnError::Vortex {
			operation: "decode",
			reason: error.to_string(),
		})?);
	}
	Ok(ColumnChunks::new(column.ty.clone(), column.nullable, column.field_type.clone(), parts))
}

fn join_parts(column: &ColumnChunks) -> Result<ArrayRef, ValueError> {
	match column.chunks.as_slice() {
		[single] => Ok(single.clone()),
		parts => {
			let dtype = match parts.first() {
				Some(part) => part.dtype().clone(),
				None => dtype_of(&column.field_type, column.nullable),
			};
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
