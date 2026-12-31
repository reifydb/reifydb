// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::row::shape::{RowFamily, id::RowShapeId};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{buffer::SeriesId, column::ColumnId, durability::Durability, object::NamespaceId},
		partition::{PartitionColumn, encode_partition_by},
		property::ColumnPropertyKind,
		series::{
			Series, SeriesEncoding, SeriesKey, SeriesPartitionMetadata, encode_series_partition_metadata,
		},
		storage::StorageId,
	},
	key::{
		namespace::NamespaceSeriesKey,
		series::{SeriesKey as SeriesStorageKey, SeriesPartitionMetadataKey},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	fragment::Fragment,
	value::{
		blob::Blob, constraint::TypeConstraint, dictionary::DictionaryId, partition::Partition,
		sumtype::SumTypeId,
	},
};

use crate::{
	CatalogStore,
	store::{
		column::create::ColumnToCreate,
		definition::{
			namespace_name, reject_columns_named_twice, reject_invalid_encoding,
			reject_invalid_partition_by, reject_invalid_time, reject_too_many_columns, reject_zero_tag,
		},
		sequence::system::SystemSequence,
		series::shape::{series, series_namespace},
	},
};

#[derive(Debug, Clone)]
pub struct SeriesColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct SeriesToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<SeriesColumnToCreate>,
	pub tag: Option<SumTypeId>,
	pub key: SeriesKey,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
	pub encoding: Option<SeriesEncoding>,
	pub durability: Durability,
}

use reifydb_value::error::ValueError;

use crate::store::time_source::write_time_source;

impl CatalogStore {
	pub(crate) fn create_series(
		txn: &mut AdminTransaction,
		to_create: SeriesToCreate,
	) -> Result<Series, ValueError> {
		Self::validate_series(&to_create)?;
		let namespace_id = to_create.namespace;
		Self::reject_existing_series(txn, namespace_id, &to_create.name)?;

		let series_id = SystemSequence::next_series_id(txn, to_create.durability)?;
		let columns = Self::insert_series_columns(txn, series_id, &to_create)?;
		let row_shape = Self::register_series_row_shape(txn, series_id, &to_create.key, &columns)?;
		Self::install_series(txn, series_id, namespace_id, &to_create, row_shape)?;
		Self::initialize_series_metadata(txn, series_id)?;
		Ok(Self::built_series(series_id, to_create, columns, row_shape))
	}

	fn register_series_row_shape(
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		key: &SeriesKey,
		columns: &[Column],
	) -> Result<RowShapeId, ValueError> {
		let fields = Self::series_shape_fields(&mut Transaction::Admin(&mut *txn), key, columns)?;
		Ok(Self::register_row_shape(
			&mut Transaction::Admin(&mut *txn),
			StorageId::Series(series_id),
			RowFamily::Series,
			fields,
		)?
		.id())
	}

	fn validate_series(to_create: &SeriesToCreate) -> Result<(), ValueError> {
		reject_invalid_partition_by(CatalogObjectKind::Series, &to_create.name, &to_create.partition_by)?;
		reject_invalid_time(CatalogObjectKind::Series, &to_create.name, &to_create.time)?;
		reject_zero_tag(CatalogObjectKind::Series, &to_create.name, to_create.tag)?;
		reject_invalid_encoding(&to_create.name, to_create.encoding.as_ref())
	}

	fn built_series(
		id: SeriesId,
		to_create: SeriesToCreate,
		columns: Vec<Column>,
		row_shape: RowShapeId,
	) -> Series {
		Series {
			id,
			namespace: to_create.namespace,
			name: to_create.name.text().to_string(),
			columns,
			row_shape,
			tag: to_create.tag,
			key: to_create.key,
			primary_key: None,
			partition_by: to_create.partition_by,
			time: to_create.time,
			encoding: to_create.encoding,
		}
	}

	#[inline]
	fn reject_existing_series(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let Some(series) = CatalogStore::find_series_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			name.text(),
		)?
		else {
			return Ok(());
		};
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::Series,
			namespace: namespace.name().to_string(),
			name: series.name,
			fragment: name.clone(),
		}
		.into())
	}

	#[inline]
	fn install_series(
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		namespace_id: NamespaceId,
		to_create: &SeriesToCreate,
		row_shape: RowShapeId,
	) -> Result<(), ValueError> {
		Self::store_series(txn, series_id, namespace_id, to_create, row_shape)?;
		Self::link_series_to_namespace(txn, namespace_id, series_id, to_create.name.text())
	}

	fn store_series(
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		namespace: NamespaceId,
		to_create: &SeriesToCreate,
		row_shape: RowShapeId,
	) -> Result<(), ValueError> {
		let mut row = series::allocate();
		series::set_row_shape(&mut row, row_shape.0);
		series::set_id(&mut row, series_id.number());
		series::set_namespace(&mut row, u64::from(namespace));
		series::set_name(&mut row, to_create.name.text());
		series::set_tag(&mut row, to_create.tag.map(|t| *t).unwrap_or(0));
		series::set_key_column(&mut row, to_create.key.column());
		let (key_kind_u8, precision_u8) = match &to_create.key {
			SeriesKey::DateTime {
				precision,
				..
			} => (0u8, *precision as u8),
			SeriesKey::Integer {
				..
			} => (1u8, 0u8),
		};
		series::set_key_kind(&mut row, key_kind_u8);
		series::set_precision(&mut row, precision_u8);
		series::set_primary_key(&mut row, 0u64);
		series::set_partition_by(&mut row, encode_partition_by(&to_create.partition_by));

		match &to_create.encoding {
			Some(encoding) => {
				series::set_encoding_name(&mut row, &encoding.name);
				series::set_encoding_config(&mut row, &Blob::from(encoding.config.clone()));
			}
			None => series::set_encoding_config(&mut row, &Blob::from(Vec::new())),
		}

		write_time_source(&series::SHAPE, &mut row, series::TIME_DOMAIN, series::TS, &to_create.time);

		txn.set(vec![(SeriesStorageKey::new(series_id).into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_series_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		series_id: SeriesId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = series_namespace::allocate();
		series_namespace::set_id(&mut row, series_id.number());
		series_namespace::set_name(&mut row, name);

		txn.set(vec![(NamespaceSeriesKey::new(namespace, series_id).into(), row.freeze().into())])?;

		Ok(())
	}

	fn insert_series_columns(
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		to_create: &SeriesToCreate,
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::Series, &to_create.name, to_create.columns.len())?;
		let namespace = namespace_name(txn, to_create.namespace)?;
		reject_columns_named_twice(
			CatalogObjectKind::Series,
			&namespace,
			&to_create.name,
			to_create.columns.iter().map(|column| (&column.name, &column.constraint)),
		)?;
		let mut columns = Vec::new();
		for col in to_create.columns.iter() {
			columns.push(CatalogStore::create_column(
				txn,
				series_id,
				ColumnToCreate {
					fragment: Some(col.fragment.clone()),
					namespace_name: String::new(),
					object_name: String::new(),
					column: col.name.text().to_string(),
					constraint: col.constraint.clone(),
					properties: col.properties.clone(),
					auto_increment: false,
					dictionary_id: col.dictionary_id,
				},
			)?);
		}

		Ok(columns)
	}

	fn initialize_series_metadata(txn: &mut AdminTransaction, series_id: SeriesId) -> Result<(), ValueError> {
		let row = encode_series_partition_metadata(&SeriesPartitionMetadata::new());
		txn.set(vec![(
			SeriesPartitionMetadataKey::new(series_id, Partition::default()).into(),
			row.into_bytes(),
		)])?;
		Ok(())
	}

	pub(crate) fn create_series_with_id(
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		to_create: SeriesToCreate,
		column_ids: &[ColumnId],
	) -> Result<Series, ValueError> {
		assert_eq!(column_ids.len(), to_create.columns.len(), "column_ids length must match columns length");
		Self::validate_series(&to_create)?;

		let namespace_id = to_create.namespace;
		let columns = Self::insert_series_columns_with_ids(txn, series_id, &to_create, column_ids)?;
		let row_shape = Self::register_series_row_shape(txn, series_id, &to_create.key, &columns)?;
		Self::install_series(txn, series_id, namespace_id, &to_create, row_shape)?;
		Self::initialize_series_metadata(txn, series_id)?;
		Ok(Self::built_series(series_id, to_create, columns, row_shape))
	}

	fn insert_series_columns_with_ids(
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		to_create: &SeriesToCreate,
		column_ids: &[ColumnId],
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::Series, &to_create.name, to_create.columns.len())?;
		let mut columns = Vec::new();
		for (col, &col_id) in to_create.columns.iter().zip(column_ids.iter()) {
			columns.push(CatalogStore::create_column_with_id(
				txn,
				col_id,
				series_id,
				ColumnToCreate {
					fragment: Some(col.fragment.clone()),
					namespace_name: String::new(),
					object_name: String::new(),
					column: col.name.text().to_string(),
					constraint: col.constraint.clone(),
					properties: col.properties.clone(),
					auto_increment: false,
					dictionary_id: col.dictionary_id,
				},
			)?);
		}

		Ok(columns)
	}
}

#[cfg(test)]
mod tests;
