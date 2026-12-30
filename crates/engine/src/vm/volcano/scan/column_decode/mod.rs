// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_catalog_api::catalog::encoding::deserialize_encoding_config;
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
use vortex_array::ArrayRef;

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
		let (stored, system) = split_stored(&data);
		let user_fields = list_user_fields(&header);
		let config = deserialize_encoding_config(&header.name, &header.config)?;
		let bound = encoding.bind(&user_fields, &config)?;
		let names: Vec<&str> = user_fields.iter().map(|field| field.name.as_str()).collect();
		let needs = bound.needs(&names);
		let mut user: Vec<Vec<ArrayRef>> = vec![Vec::new(); names.len()];
		for (part, rows) in chunk_windows(&header, &stored, emit.clone())? {
			let arrays = stored.iter().map(|column| column.chunks[part].clone()).collect::<Vec<_>>();
			let picked = select_stored(&header.name, &bound.stored_fields(), &arrays, &needs)?;
			let decoded = bound.decode_range(header.version, &names, picked, rows.clone())?;
			refuse_row_change(&header, rows.len(), &decoded)?;
			refuse_field_change(&header, &user_fields, &decoded)?;
			for (column, array) in user.iter_mut().zip(decoded) {
				column.push(array);
			}
		}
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
	stored: Vec<ColumnChunks>,
	system: Vec<SystemEntry>,
}

impl SplitColumns {
	fn add(&mut self, entry: &(String, ValueType, bool), chunks: &ColumnChunks) {
		match SystemColumn::from_name(&entry.0) {
			Some(_) => self.add_system(entry, chunks),
			None => self.add_stored(chunks),
		}
	}

	fn add_system(&mut self, entry: &(String, ValueType, bool), chunks: &ColumnChunks) {
		self.system.push((entry.clone(), chunks.clone()));
	}

	fn add_stored(&mut self, chunks: &ColumnChunks) {
		self.stored.push(chunks.clone());
	}
}

fn split_stored(data: &BlockData) -> (Vec<ColumnChunks>, Vec<SystemEntry>) {
	let mut split = SplitColumns::default();
	for (entry, chunks) in data.schema.iter().zip(&data.columns) {
		split.add(entry, chunks);
	}
	(split.stored, split.system)
}

fn chunk_windows(
	header: &BlockEncodingHeader,
	stored: &[ColumnChunks],
	emit: Range<usize>,
) -> Result<Vec<(usize, Range<usize>)>, ValueError> {
	let lengths: Vec<usize> =
		stored.first().map_or_else(Vec::new, |column| column.chunks.iter().map(|chunk| chunk.len()).collect());
	if stored.iter().any(|column| !column.chunks.iter().map(|chunk| chunk.len()).eq(lengths.iter().copied())) {
		return Err(StoreColumnError::PersistDeserialize {
			reason: format!(
				"the stored columns of the '{}' encoded block have unaligned chunks",
				header.name
			),
		}
		.into());
	}
	let mut windows = Vec::with_capacity(lengths.len());
	let mut first_row = 0usize;
	for (part, rows) in lengths.into_iter().enumerate() {
		let end = first_row + rows;
		let start = emit.start.clamp(first_row, end);
		let stop = emit.end.clamp(first_row, end);
		if start < stop {
			windows.push((part, start - first_row..stop - first_row));
		}
		first_row = end;
	}
	Ok(windows)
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

fn assemble_block(header: BlockEncodingHeader, user: Vec<Vec<ArrayRef>>, system: Vec<SystemEntry>) -> BlockData {
	let mut schema = Vec::with_capacity(header.user.len() + system.len());
	let mut columns = Vec::with_capacity(header.user.len() + system.len());
	for (column, parts) in header.user.iter().zip(user) {
		columns.push(ColumnChunks::new(column.ty.clone(), column.nullable, column.field_type.clone(), parts));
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

#[cfg(test)]
pub(crate) mod tests;
