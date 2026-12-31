// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::row::shape::{RowFamily, id::RowShapeId};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{buffer::RingBufferId, column::ColumnId, durability::Durability, object::NamespaceId},
		partition::{PartitionColumn, encode_partition_by},
		property::ColumnPropertyKind,
		ringbuffer::{RingBuffer, RingBufferMetadata, encode_ringbuffer_metadata},
		storage::StorageId,
	},
	key::{
		namespace::NamespaceRingBufferKey,
		ringbuffer::{RingBufferKey, RingBufferMetadataKey},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId},
};

use crate::{
	CatalogStore,
	store::{
		column::create::ColumnToCreate,
		definition::{
			namespace_name, reject_columns_named_twice, reject_invalid_partition_by, reject_invalid_time,
			reject_too_many_columns, reject_zero_capacity,
		},
		ringbuffer::shape::{ringbuffer, ringbuffer_namespace},
		sequence::system::SystemSequence,
	},
};

#[derive(Debug, Clone)]
pub struct RingBufferColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct RingBufferToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<RingBufferColumnToCreate>,
	pub capacity: u64,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
	pub durability: Durability,
}

use reifydb_value::error::ValueError;

use crate::store::time_source::write_time_source;

impl CatalogStore {
	pub(crate) fn create_ringbuffer(
		txn: &mut AdminTransaction,
		to_create: RingBufferToCreate,
	) -> Result<RingBuffer, ValueError> {
		Self::validate_ringbuffer(&to_create)?;
		let namespace_id = to_create.namespace;
		Self::reject_existing_ringbuffer(txn, namespace_id, &to_create.name)?;

		let ringbuffer_id = SystemSequence::next_ringbuffer_id(txn, to_create.durability)?;
		let is_partitioned = !to_create.partition_by.is_empty();

		let columns = Self::insert_ringbuffer_columns(txn, ringbuffer_id, to_create.clone())?;
		let fields = Self::column_shape_fields(&mut Transaction::Admin(&mut *txn), &columns)?;
		let row_shape = Self::register_row_shape(
			&mut Transaction::Admin(&mut *txn),
			StorageId::RingBuffer(ringbuffer_id),
			RowFamily::RingBuffer,
			fields,
		)?
		.id();
		Self::store_ringbuffer(txn, ringbuffer_id, namespace_id, &to_create, row_shape)?;
		Self::link_ringbuffer_to_namespace(txn, namespace_id, ringbuffer_id, to_create.name.text())?;
		let built = Self::ringbuffer_without_columns(ringbuffer_id, &to_create, row_shape);
		if !is_partitioned {
			Self::initialize_ringbuffer_metadata(txn, ringbuffer_id)?;
		}
		Ok(RingBuffer {
			columns,
			..built
		})
	}

	fn validate_ringbuffer(to_create: &RingBufferToCreate) -> Result<(), ValueError> {
		reject_invalid_partition_by(CatalogObjectKind::RingBuffer, &to_create.name, &to_create.partition_by)?;
		reject_zero_capacity(CatalogObjectKind::RingBuffer, &to_create.name, to_create.capacity)?;
		reject_invalid_time(CatalogObjectKind::RingBuffer, &to_create.name, &to_create.time)
	}

	fn ringbuffer_without_columns(
		id: RingBufferId,
		to_create: &RingBufferToCreate,
		row_shape: RowShapeId,
	) -> RingBuffer {
		RingBuffer {
			id,
			namespace: to_create.namespace,
			name: to_create.name.text().to_string(),
			columns: Vec::new(),
			row_shape,
			capacity: to_create.capacity,
			primary_key: None,
			partition_by: to_create.partition_by.clone(),
			time: to_create.time.clone(),
		}
	}

	#[inline]
	fn reject_existing_ringbuffer(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let Some(ringbuffer) = CatalogStore::find_ringbuffer_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			name.text(),
		)?
		else {
			return Ok(());
		};
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::RingBuffer,
			namespace: namespace.name().to_string(),
			name: ringbuffer.name,
			fragment: name.clone(),
		}
		.into())
	}

	fn store_ringbuffer(
		txn: &mut AdminTransaction,
		ringbuffer: RingBufferId,
		namespace: NamespaceId,
		to_create: &RingBufferToCreate,
		row_shape: RowShapeId,
	) -> Result<(), ValueError> {
		let mut row = ringbuffer::allocate();
		ringbuffer::set_row_shape(&mut row, row_shape.0);
		ringbuffer::set_id(&mut row, ringbuffer.number());
		ringbuffer::set_namespace(&mut row, u64::from(namespace));
		ringbuffer::set_name(&mut row, to_create.name.text());
		ringbuffer::set_capacity(&mut row, to_create.capacity);

		ringbuffer::set_primary_key(&mut row, 0u64);
		ringbuffer::set_partition_by(&mut row, encode_partition_by(&to_create.partition_by));

		write_time_source(
			&ringbuffer::SHAPE,
			&mut row,
			ringbuffer::TIME_DOMAIN,
			ringbuffer::TS,
			&to_create.time,
		);

		txn.set(vec![(RingBufferKey::new(ringbuffer).into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_ringbuffer_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		ringbuffer: RingBufferId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = ringbuffer_namespace::allocate();
		ringbuffer_namespace::set_id(&mut row, ringbuffer.number());
		ringbuffer_namespace::set_name(&mut row, name);

		txn.set(vec![(NamespaceRingBufferKey::new(namespace, ringbuffer).into(), row.freeze().into())])?;

		Ok(())
	}

	fn insert_ringbuffer_columns(
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		to_create: RingBufferToCreate,
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::RingBuffer, &to_create.name, to_create.columns.len())?;
		let namespace = namespace_name(txn, to_create.namespace)?;
		reject_columns_named_twice(
			CatalogObjectKind::RingBuffer,
			&namespace,
			&to_create.name,
			to_create.columns.iter().map(|column| (&column.name, &column.constraint)),
		)?;
		let mut columns = Vec::new();
		for col in to_create.columns.into_iter() {
			columns.push(CatalogStore::create_column(
				txn,
				ringbuffer_id,
				ColumnToCreate {
					fragment: Some(col.fragment.clone()),
					namespace_name: String::new(),
					object_name: String::new(),
					column: col.name.text().to_string(),
					constraint: col.constraint,
					properties: col.properties,
					auto_increment: col.auto_increment,
					dictionary_id: col.dictionary_id,
				},
			)?);
		}

		Ok(columns)
	}

	fn initialize_ringbuffer_metadata(
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
	) -> Result<(), ValueError> {
		let row = encode_ringbuffer_metadata(&RingBufferMetadata::default());
		txn.set(vec![(RingBufferMetadataKey::new(ringbuffer_id).into(), row.into_bytes())])?;
		Ok(())
	}

	pub(crate) fn create_ringbuffer_with_id(
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		to_create: RingBufferToCreate,
		column_ids: &[ColumnId],
	) -> Result<RingBuffer, ValueError> {
		assert_eq!(column_ids.len(), to_create.columns.len(), "column_ids length must match columns length");
		Self::validate_ringbuffer(&to_create)?;

		let namespace_id = to_create.namespace;

		let is_partitioned = !to_create.partition_by.is_empty();

		let columns =
			Self::insert_ringbuffer_columns_with_ids(txn, ringbuffer_id, to_create.clone(), column_ids)?;
		let fields = Self::column_shape_fields(&mut Transaction::Admin(&mut *txn), &columns)?;
		let row_shape = Self::register_row_shape(
			&mut Transaction::Admin(&mut *txn),
			StorageId::RingBuffer(ringbuffer_id),
			RowFamily::RingBuffer,
			fields,
		)?
		.id();
		Self::store_ringbuffer(txn, ringbuffer_id, namespace_id, &to_create, row_shape)?;
		Self::link_ringbuffer_to_namespace(txn, namespace_id, ringbuffer_id, to_create.name.text())?;
		let built = Self::ringbuffer_without_columns(ringbuffer_id, &to_create, row_shape);
		if !is_partitioned {
			Self::initialize_ringbuffer_metadata(txn, ringbuffer_id)?;
		}

		Ok(RingBuffer {
			columns,
			..built
		})
	}

	fn insert_ringbuffer_columns_with_ids(
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		to_create: RingBufferToCreate,
		column_ids: &[ColumnId],
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::RingBuffer, &to_create.name, to_create.columns.len())?;
		let mut columns = Vec::new();
		for (col, &col_id) in to_create.columns.into_iter().zip(column_ids.iter()) {
			columns.push(CatalogStore::create_column_with_id(
				txn,
				col_id,
				ringbuffer_id,
				ColumnToCreate {
					fragment: Some(col.fragment.clone()),
					namespace_name: String::new(),
					object_name: String::new(),
					column: col.name.text().to_string(),
					constraint: col.constraint,
					properties: col.properties,
					auto_increment: col.auto_increment,
					dictionary_id: col.dictionary_id,
				},
			)?);
		}

		Ok(columns)
	}
}

#[cfg(test)]
mod tests;
