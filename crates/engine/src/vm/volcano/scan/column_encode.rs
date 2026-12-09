// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::once, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_core::{
	interface::catalog::series::{Series, SeriesEncoding},
	value::batch::batch,
};
use reifydb_extension::block_encoding::{BlockField, error::BlockEncodingError, registry::BlockEncodings};
use reifydb_store_column::{
	block::{BlockData, BlockEncodingHeader, BlockUserColumn},
	compress::Compressor,
	convert::{dtype_of, to_arrow, to_vortex},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	value::{
		system_columns::SystemColumn,
		value_type::ValueType,
	},
};
use vortex_array::ArrayRef as VortexArrayRef;
use vortex_session::VortexSession;

pub fn compress_columns(
	columns: Vec<(String, ValueType, (FieldRef, ArrayRef))>,
	compressor: &Compressor,
) -> Result<BlockData, ValueError> {
	let mut schema = Vec::with_capacity(columns.len());
	let mut chunked = Vec::with_capacity(columns.len());
	for (name, ty, column) in columns {
		let chunks = compressor.compress(ty.clone(), &column)?;
		schema.push((name, ty, chunks.nullable));
		chunked.push(chunks);
	}
	Ok(BlockData::new(Arc::new(schema), chunked))
}

pub fn encode_series_block(
	columns: Vec<(String, ValueType, (FieldRef, ArrayRef))>,
	series: &Series,
	encoding: &SeriesEncoding,
	encodings: &BlockEncodings,
	compressor: &Compressor,
) -> Result<BlockData, ValueError> {
	let session = compressor.session();
	let (system, mut user): (Vec<_>, Vec<_>) =
		columns.into_iter().partition(|(name, _, _)| SystemColumn::from_name(name).is_some());
	let name = encoding.name.as_str();
	let expected = series.encoding_user_fields();
	if user.iter().all(|(_, _, (_, array))| array.is_empty()) {
		for ((column, _, (field, _)), want) in user.iter_mut().zip(&expected) {
			if column == want.name() {
				*field = Arc::clone(want);
			}
		}
	}
	let user_batch = batch(user.iter().map(|(_, _, column)| column.clone()).collect())?;
	if user_batch.schema().fields().iter().ne(expected.iter()) {
		return Err(BlockEncodingError::UserFieldsDiffer {
			name: name.to_string(),
			series: series.name.clone(),
		}
		.into());
	}
	let rows = user_batch.num_rows();
	let user_fields =
		user.iter().map(|(_, _, (field, _))| BlockField::from_field(field)).collect::<Result<Vec<_>, _>>()?;
	let user_arrays =
		user.iter().map(|(_, _, column)| to_vortex(session, column)).collect::<Result<Vec<_>, _>>()?;
	let block_encoding = encodings.get(name).ok_or_else(|| BlockEncodingError::UnknownName {
		name: name.to_string(),
		fragment: Fragment::None,
	})?;
	let config = deserialize_encoding_config(&encoding.name, &encoding.config)?;
	let bound = block_encoding.bind(&user_fields, &config)?;
	let stored_fields = bound.stored_fields();
	let stored = bound.encode(user_arrays.clone())?;
	if let Some(changed) = stored.iter().find(|array| array.len() != rows) {
		return Err(BlockEncodingError::RowCountChanged {
			name: name.to_string(),
			before: rows,
			after: changed.len(),
		}
		.into());
	}
	if !stored_arrays_match(session, &stored_fields, &stored)? {
		return Err(BlockEncodingError::StoredFieldsDiffer {
			name: name.to_string(),
		}
		.into());
	}
	for column in once(series.key.column()).chain(series.tag.is_some().then_some("tag")) {
		let changed = || BlockEncodingError::PassThroughValuesChanged {
			name: name.to_string(),
			column: column.to_string(),
		};
		let user_column = user_batch.column_by_name(column).ok_or_else(changed)?;
		let Some(index) = stored_fields.iter().position(|field| field.name == column) else {
			return Err(changed().into());
		};
		let field = &stored_fields[index];
		let (_, stored_column) = to_arrow(session, &field.name, &field.field_type, stored[index].clone())?;
		if stored_column.as_ref() != user_column.as_ref() {
			return Err(changed().into());
		}
	}
	reifydb_assertions! {
		let decoded = bound.decode(block_encoding.version(), stored.clone())?;
		let lossless = decoded.len() == user_fields.len()
			&& user_fields.iter().zip(decoded).zip(user_batch.columns()).try_fold(true, |same, ((field, array), original)| {
				let (_, restored) = to_arrow(session, &field.name, &field.field_type, array)?;
				Ok::<bool, ValueError>(same && restored.as_ref() == original.as_ref())
			})?;
		assert!(
			lossless,
			"block encoding '{name}' is lossy: decode(encode(block)) differs from the sealed block, so a column read would return rows that were never written"
		);
	}
	let mut user_columns = Vec::with_capacity(user.len());
	for ((column, ty, _), field) in user.iter().zip(&user_fields) {
		user_columns.push(BlockUserColumn {
			name: column.clone(),
			ty: ty.clone(),
			nullable: field.nullable,
			field_type: field.field_type.clone(),
		});
	}
	let mut out = Vec::with_capacity(stored.len() + system.len());
	for (field, array) in stored_fields.iter().zip(stored) {
		let ty = field.field_type.value_type.clone().ok_or_else(|| BlockEncodingError::UnsupportedStoredType {
			name: name.to_string(),
			field: field.name.clone(),
		})?;
		let (arrow_field, arrow_array) = to_arrow(session, &field.name, &field.field_type, array)?;
		let arrow_field = Arc::new(arrow_field.as_ref().clone().with_nullable(field.nullable));
		out.push((field.name.clone(), ty, (arrow_field, arrow_array)));
	}
	out.extend(system);
	let header = BlockEncodingHeader {
		name: name.to_string(),
		version: block_encoding.version(),
		config: encoding.config.clone(),
		user: user_columns,
	};
	Ok(compress_columns(out, compressor)?.with_block_encoding(Some(header)))
}

fn stored_arrays_match(
	session: &VortexSession,
	fields: &[BlockField],
	arrays: &[VortexArrayRef],
) -> Result<bool, ValueError> {
	if fields.len() != arrays.len() {
		return Ok(false);
	}
	for (field, array) in fields.iter().zip(arrays) {
		if array.dtype() != &dtype_of(session, &field.name, &field.field_type, field.nullable)? {
			return Ok(false);
		}
	}
	Ok(true)
}
