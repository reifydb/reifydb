// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_core::value::batch::{batch, combine::concat_columns};
use reifydb_extension::block_encoding::{error::BlockEncodingError, registry::BlockEncodings};
use reifydb_store_column::{
	block::{BlockData, ColumnChunks, Schema},
	convert::{to_arrow, to_vortex},
	predicate::{Predicate, evaluate},
	selection::Selection,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{system_columns::SystemColumn, value_type::field::to_field},
};
use vortex_session::VortexSession;

pub enum Decoded {
	Skip(Schema),
	Block(BlockData),
}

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

	pub fn decode(&self, data: BlockData, predicate: Option<&Predicate>) -> Result<Decoded, ValueError> {
		let Some(header) = data.block_encoding.clone() else {
			return Ok(Decoded::Block(data));
		};
		if let Some(predicate) = predicate
			&& matches!(evaluate(&data, predicate, &self.session)?, Selection::None_)
		{
			let mut schema: Vec<_> =
				header.user.iter().map(|c| (c.name.clone(), c.ty.clone(), c.nullable)).collect();
			schema.extend(data
				.schema
				.iter()
				.filter(|(name, _, _)| SystemColumn::from_name(name).is_some())
				.cloned());
			return Ok(Decoded::Skip(Arc::new(schema)));
		}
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
			stored.push(concat_columns(&parts)?);
		}
		let user_fields: Vec<_> = header
			.user
			.iter()
			.map(|c| Arc::new(to_field(&c.name, &c.field_type).with_nullable(c.nullable)))
			.collect();
		let config = deserialize_encoding_config(&header.name, &header.config)?;
		let bound = encoding.bind(&user_fields, &config)?;
		let user = bound.decode(header.version, batch(stored)?)?;
		if user.num_rows() != rows {
			return Err(BlockEncodingError::RowCountChanged {
				name: header.name.clone(),
				before: rows,
				after: user.num_rows(),
			}
			.into());
		}
		let decoded: Vec<_> =
			user.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
		let expected: Vec<_> = user_fields.iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
		if decoded != expected {
			return Err(BlockEncodingError::DecodedFieldsDiffer {
				name: header.name.clone(),
			}
			.into());
		}
		let mut schema = Vec::with_capacity(header.user.len() + system.len());
		let mut columns = Vec::with_capacity(header.user.len() + system.len());
		for ((column, field), array) in header.user.iter().zip(&user_fields).zip(user.columns()) {
			let imported = to_vortex(&self.session, &(Arc::clone(field), Arc::clone(array)))?;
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
		Ok(Decoded::Block(BlockData::new(Arc::new(schema), columns)))
	}
}

#[cfg(test)]
pub(crate) mod tests;
