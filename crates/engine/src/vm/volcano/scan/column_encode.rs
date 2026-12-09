// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::once, sync::Arc};

use reifydb_catalog::store::series::shape::deserialize_encoding_config;
use reifydb_core::interface::catalog::series::{Series, SeriesEncoding};
use reifydb_extension::block_encoding::{BlockField, error::BlockEncodingError, registry::BlockEncodings};
use reifydb_store_column::{
	block::{BlockData, BlockEncodingHeader, BlockUserColumn},
	compress::Compressor,
	native::{NativeColumn, column_values, dtype_of, nullable, with_nullable},
};
use reifydb_value::{error::ValueError, fragment::Fragment, reifydb_assertions, value::system_columns::SystemColumn};
use vortex_array::ArrayRef;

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
	let (system, user): (Vec<_>, Vec<_>) =
		columns.into_iter().partition(|column| SystemColumn::from_name(&column.name).is_some());
	let name = encoding.name.as_str();
	let expected: Vec<BlockField> = series
		.encoding_user_fields()
		.into_iter()
		.map(|(name, field_type)| BlockField {
			name,
			nullable: nullable(&field_type),
			field_type,
		})
		.collect();
	let rows = user.first().map(|column| column.array.len()).unwrap_or(0);
	let mut user_fields: Vec<BlockField> = user
		.iter()
		.map(|column| BlockField {
			name: column.name.clone(),
			field_type: column.field_type.clone(),
			nullable: nullable(&column.field_type),
		})
		.collect();
	if rows == 0 {
		for (field, want) in user_fields.iter_mut().zip(&expected) {
			if field.name == want.name {
				*field = want.clone();
			}
		}
	}
	if user_fields != expected {
		return Err(BlockEncodingError::UserFieldsDiffer {
			name: name.to_string(),
			series: series.name.clone(),
		}
		.into());
	}
	let user_arrays: Vec<ArrayRef> = user.iter().map(|column| column.array.clone()).collect();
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
	if !stored_arrays_match(&stored_fields, &stored) {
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
		let Some(user_index) = user_fields.iter().position(|field| field.name == column) else {
			return Err(changed().into());
		};
		let Some(index) = stored_fields.iter().position(|field| field.name == column) else {
			return Err(changed().into());
		};
		let given = column_values(&user_arrays[user_index], &user_fields[user_index].field_type, session)?;
		let kept = column_values(&stored[index], &stored_fields[index].field_type, session)?;
		if kept != given {
			return Err(changed().into());
		}
	}
	reifydb_assertions! {
		let decoded = bound.decode(block_encoding.version(), stored.clone())?;
		let lossless = decoded.len() == user_fields.len()
			&& user_fields.iter().zip(decoded).zip(&user_arrays).try_fold(true, |same, ((field, array), original)| {
				let restored = column_values(&array, &field.field_type, session)?;
				let written = column_values(original, &field.field_type, session)?;
				Ok::<bool, ValueError>(same && restored == written)
			})?;
		assert!(
			lossless,
			"block encoding '{name}' is lossy: decode(encode(block)) differs from the sealed block, so a column read would return rows that were never written"
		);
	}
	let mut user_columns = Vec::with_capacity(user.len());
	for (column, field) in user.iter().zip(&user_fields) {
		user_columns.push(BlockUserColumn {
			name: column.name.clone(),
			ty: column.ty.clone(),
			nullable: field.nullable,
			field_type: field.field_type.clone(),
		});
	}
	let mut out = Vec::with_capacity(stored.len() + system.len());
	for (field, array) in stored_fields.iter().zip(stored) {
		let ty = field.field_type.value_type.clone().ok_or_else(|| {
			BlockEncodingError::UnsupportedStoredType {
				name: name.to_string(),
				field: field.name.clone(),
			}
		})?;
		out.push(NativeColumn {
			name: field.name.clone(),
			ty,
			field_type: with_nullable(field.field_type.clone(), field.nullable),
			array,
		});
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

fn stored_arrays_match(fields: &[BlockField], arrays: &[ArrayRef]) -> bool {
	fields.len() == arrays.len()
		&& fields
			.iter()
			.zip(arrays)
			.all(|(field, array)| array.dtype() == &dtype_of(&field.field_type, field.nullable))
}
