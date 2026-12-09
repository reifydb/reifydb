// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_core::value::batch::combine::concat_columns;
use reifydb_extension::block_encoding::{BlockField, error::BlockEncodingError, registry::BlockEncodings};
use reifydb_store_column::{
	block::{BlockData, ColumnChunks},
	convert::{dtype_of, to_arrow, to_vortex},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{system_columns::SystemColumn, value_type::field::to_field},
};
use vortex_array::ArrayRef;
use vortex_session::VortexSession;

pub struct BlockDecoder {
	encodings: BlockEncodings,
	session: VortexSession,
}

impl BlockDecoder {
	pub fn new(encodings: BlockEncodings, session: VortexSession) -> Self {
		Self {
			encodings,
			session,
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
			let mut parts = Vec::with_capacity(chunks.chunks.len());
			for chunk in &chunks.chunks {
				parts.push(to_arrow(&self.session, name, &chunks.field_type, chunk.clone())?);
			}
			stored.push(to_vortex(&self.session, &concat_columns(&parts)?)?);
		}
		let user_fields = header
			.user
			.iter()
			.map(|c| BlockField::from_field(&Arc::new(to_field(&c.name, &c.field_type).with_nullable(c.nullable))))
			.collect::<Result<Vec<_>, _>>()?;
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
		if !self.decoded_arrays_match(&user_fields, &user)? {
			return Err(BlockEncodingError::DecodedFieldsDiffer {
				name: header.name.clone(),
			}
			.into());
		}
		let mut schema = Vec::with_capacity(header.user.len() + system.len());
		let mut columns = Vec::with_capacity(header.user.len() + system.len());
		for (column, array) in header.user.iter().zip(user) {
			let (field, exported) = to_arrow(&self.session, &column.name, &column.field_type, array)?;
			let field = Arc::new(field.as_ref().clone().with_nullable(column.nullable));
			let imported = to_vortex(&self.session, &(field, exported))?;
			columns.push(ColumnChunks::single(
				column.ty.clone(),
				column.nullable,
				column.field_type.clone(),
				imported,
			));
			schema.push((column.name.clone(), column.ty.clone(), column.nullable));
		}
		for (entry, chunks) in system {
			schema.push(entry);
			columns.push(chunks);
		}
		Ok(BlockData::new(Arc::new(schema), columns))
	}

	fn decoded_arrays_match(&self, fields: &[BlockField], arrays: &[ArrayRef]) -> Result<bool, ValueError> {
		if fields.len() != arrays.len() {
			return Ok(false);
		}
		for (field, array) in fields.iter().zip(arrays) {
			let expected = dtype_of(&self.session, &field.name, &field.field_type, field.nullable)?;
			if !array.dtype().eq_ignore_nullability(&expected) {
				return Ok(false);
			}
		}
		Ok(true)
	}
}

#[cfg(test)]
pub(crate) mod tests;
