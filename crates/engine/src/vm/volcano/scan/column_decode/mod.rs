// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_extension::block_encoding::{BlockField, error::BlockEncodingError, registry::BlockEncodings};
use reifydb_store_column::{
	block::{BlockData, ColumnChunks},
	error::StoreColumnError,
	native::{dtype_of, with_nullable},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::system_columns::SystemColumn};
use vortex_array::{ArrayRef, IntoArray, arrays::ChunkedArray};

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
		let rows = data.len();
		let mut stored = Vec::new();
		let mut system = Vec::new();
		for ((name, ty, nullable), chunks) in data.schema.iter().zip(&data.columns) {
			if SystemColumn::from_name(name).is_some() {
				system.push(((name.clone(), ty.clone(), *nullable), chunks.clone()));
				continue;
			}
			stored.push(whole(name, chunks)?);
		}
		let user_fields = header
			.user
			.iter()
			.map(|c| BlockField {
				name: c.name.clone(),
				field_type: with_nullable(c.field_type.clone(), c.nullable),
				nullable: c.nullable,
			})
			.collect::<Vec<_>>();
		let config = deserialize_encoding_config(&header.name, &header.config)?;
		let bound = encoding.bind(&user_fields, &config)?;
		let user = bound.decode(header.version, stored)?;
		if let Some(changed) = user.iter().find(|array| array.len() != rows) {
			return Err(BlockEncodingError::RowCountChanged {
				name: header.name.clone(),
				before: rows,
				after: changed.len(),
			}
			.into());
		}
		if !decoded_arrays_match(&user_fields, &user) {
			return Err(BlockEncodingError::DecodedFieldsDiffer {
				name: header.name.clone(),
			}
			.into());
		}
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
		Ok(BlockData::new(Arc::new(schema), columns))
	}
}

fn decoded_arrays_match(fields: &[BlockField], arrays: &[ArrayRef]) -> bool {
	fields.len() == arrays.len()
		&& fields.iter().zip(arrays).all(|(field, array)| {
			array.dtype().eq_ignore_nullability(&dtype_of(&field.field_type, field.nullable))
		})
}

fn whole(name: &str, chunks: &ColumnChunks) -> Result<ArrayRef, ValueError> {
	match chunks.chunks.as_slice() {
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
