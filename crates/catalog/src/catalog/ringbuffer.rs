// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, registered::RegisteredRowShape};
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		change::CatalogTrackRingBufferChangeOperations,
		id::{buffer::RingBufferId, column::ColumnId, object::NamespaceId},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		ringbuffer::{PartitionedMetadata, RingBuffer, RingBufferMetadata},
		storage::StorageId,
	},
	internal,
};
use reifydb_transaction::{
	change::TransactionalRingBufferChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, partition::Partition},
};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::{Catalog, name::QualifiedName},
	error::NameKind,
	store::ringbuffer::create::{
		RingBufferColumnToCreate as StoreRingBufferColumnToCreate,
		RingBufferToCreate as StoreRingBufferToCreate,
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
}

impl RingBufferToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

impl From<RingBufferColumnToCreate> for StoreRingBufferColumnToCreate {
	fn from(col: RingBufferColumnToCreate) -> Self {
		StoreRingBufferColumnToCreate {
			name: col.name,
			fragment: col.fragment,
			constraint: col.constraint,
			properties: col.properties,
			auto_increment: col.auto_increment,
			dictionary_id: col.dictionary_id,
		}
	}
}

impl From<RingBufferToCreate> for StoreRingBufferToCreate {
	fn from(to_create: RingBufferToCreate) -> Self {
		StoreRingBufferToCreate {
			name: to_create.name,
			namespace: to_create.namespace,
			columns: to_create.columns.into_iter().map(|c| c.into()).collect(),
			capacity: to_create.capacity,
			partition_by: to_create.partition_by,
			time: to_create.time,
		}
	}
}

impl Catalog {
	pub fn get_or_create_ringbuffer_shape(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
	) -> Result<RegisteredRowShape, ValueError> {
		let fields = self.column_shape_fields(txn, &ringbuffer.columns)?;
		self.get_or_create_row_shape(txn, RowFamily::RingBuffer, fields)
	}

	pub fn find_ringbuffer_shape(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
	) -> Result<RegisteredRowShape, ValueError> {
		let fields = self.column_shape_fields(txn, &ringbuffer.columns)?;
		self.find_row_shape(txn, RowFamily::RingBuffer, fields)
	}

	#[instrument(name = "catalog::ringbuffer::find", level = "trace", skip(self, txn))]
	pub fn find_ringbuffer(
		&self,
		txn: &mut Transaction<'_>,
		id: RingBufferId,
	) -> Result<Option<RingBuffer>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(ringbuffer) = self.cache.find_ringbuffer_at(id, cmd.version()) {
					return Ok(Some(ringbuffer));
				}
				if let Some(ringbuffer) =
					CatalogStore::find_ringbuffer(&mut Transaction::Command(&mut *cmd), id)?
				{
					warn!("RingBuffer {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(ringbuffer) = TransactionalRingBufferChanges::find_ringbuffer(admin, id) {
					return Ok(Some(ringbuffer.clone()));
				}
				if TransactionalRingBufferChanges::is_ringbuffer_deleted(admin, id) {
					return Ok(None);
				}
				if let Some(ringbuffer) = self.cache.find_ringbuffer_at(id, admin.version()) {
					return Ok(Some(ringbuffer));
				}
				if let Some(ringbuffer) =
					CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut *admin), id)?
				{
					warn!("RingBuffer {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(ringbuffer) = self.cache.find_ringbuffer_at(id, qry.version()) {
					return Ok(Some(ringbuffer));
				}
				if let Some(ringbuffer) =
					CatalogStore::find_ringbuffer(&mut Transaction::Query(&mut *qry), id)?
				{
					warn!("RingBuffer {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(ringbuffer) = TransactionalRingBufferChanges::find_ringbuffer(t.inner, id) {
					return Ok(Some(ringbuffer.clone()));
				}
				if TransactionalRingBufferChanges::is_ringbuffer_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(ringbuffer) =
					CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut *t.inner), id)?
				{
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::ringbuffer::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_ringbuffer_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<RingBuffer>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(ringbuffer) =
					self.cache.find_ringbuffer_by_name_at(namespace, name, cmd.version())
				{
					return Ok(Some(ringbuffer));
				}
				if let Some(ringbuffer) = CatalogStore::find_ringbuffer_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					name,
				)? {
					warn!(
						"RingBuffer '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(ringbuffer) =
					TransactionalRingBufferChanges::find_ringbuffer_by_name(admin, namespace, name)
				{
					return Ok(Some(ringbuffer.clone()));
				}
				if TransactionalRingBufferChanges::is_ringbuffer_deleted_by_name(admin, namespace, name)
				{
					return Ok(None);
				}
				if let Some(ringbuffer) =
					self.cache.find_ringbuffer_by_name_at(namespace, name, admin.version())
				{
					return Ok(Some(ringbuffer));
				}
				if let Some(ringbuffer) = CatalogStore::find_ringbuffer_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					name,
				)? {
					warn!(
						"RingBuffer '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(ringbuffer) =
					self.cache.find_ringbuffer_by_name_at(namespace, name, qry.version())
				{
					return Ok(Some(ringbuffer));
				}
				if let Some(ringbuffer) = CatalogStore::find_ringbuffer_by_name(
					&mut Transaction::Query(&mut *qry),
					namespace,
					name,
				)? {
					warn!(
						"RingBuffer '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(ringbuffer) = TransactionalRingBufferChanges::find_ringbuffer_by_name(
					t.inner, namespace, name,
				) {
					return Ok(Some(ringbuffer.clone()));
				}
				if TransactionalRingBufferChanges::is_ringbuffer_deleted_by_name(
					t.inner, namespace, name,
				) {
					return Ok(None);
				}
				if let Some(ringbuffer) = CatalogStore::find_ringbuffer_by_name(
					&mut Transaction::Admin(&mut *t.inner),
					namespace,
					name,
				)? {
					return Ok(Some(ringbuffer));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::ringbuffer::get", level = "trace", skip(self, txn))]
	pub fn get_ringbuffer(&self, txn: &mut Transaction<'_>, id: RingBufferId) -> Result<RingBuffer, ValueError> {
		self.find_ringbuffer(txn, id)?.ok_or_else(|| {
			error!(internal!(
				"RingBuffer with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				id
			))
		})
	}

	#[instrument(name = "catalog::ringbuffer::create", level = "info", skip(self, txn, to_create))]
	pub fn create_ringbuffer(
		&self,
		txn: &mut AdminTransaction,
		to_create: RingBufferToCreate,
	) -> Result<RingBuffer, ValueError> {
		self.reject_name_taken(
			&mut Transaction::Admin(&mut *txn),
			to_create.qualified(),
			NameKind::RingBuffer,
		)?;
		let ringbuffer = CatalogStore::create_ringbuffer(txn, to_create.into())?;
		txn.track_ringbuffer_created(ringbuffer.clone())?;

		self.get_or_create_ringbuffer_shape(&mut Transaction::Admin(&mut *txn), &ringbuffer)?;

		Ok(ringbuffer)
	}

	pub fn create_ringbuffer_with_id(
		&self,
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		to_create: RingBufferToCreate,
		column_ids: &[ColumnId],
	) -> Result<RingBuffer, ValueError> {
		let ringbuffer =
			CatalogStore::create_ringbuffer_with_id(txn, ringbuffer_id, to_create.into(), column_ids)?;
		txn.track_ringbuffer_created(ringbuffer.clone())?;

		self.get_or_create_ringbuffer_shape(&mut Transaction::Admin(&mut *txn), &ringbuffer)?;

		Ok(ringbuffer)
	}

	#[instrument(name = "catalog::ringbuffer::drop", level = "info", skip(self, txn))]
	pub fn drop_ringbuffer(&self, txn: &mut AdminTransaction, ringbuffer: RingBuffer) -> Result<(), ValueError> {
		CatalogStore::drop_ringbuffer(txn, ringbuffer.id)?;
		txn.track_ringbuffer_deleted(ringbuffer)?;
		Ok(())
	}

	#[instrument(name = "catalog::ringbuffer::list", level = "trace", skip(self, txn))]
	pub fn list_ringbuffers(&self, txn: &mut Transaction<'_>) -> Result<Vec<RingBuffer>, ValueError> {
		CatalogStore::list_ringbuffers(txn)
	}

	#[instrument(name = "catalog::ringbuffer::list_partitions", level = "trace", skip(self, txn))]
	pub fn list_ringbuffer_partitions(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Vec<PartitionedMetadata>, ValueError> {
		CatalogStore::list_ringbuffer_partitions(txn, storage)
	}

	#[instrument(name = "catalog::ringbuffer::find_partition", level = "trace", skip(self, txn))]
	pub fn find_ringbuffer_partition(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
		partition: Partition,
	) -> Result<Option<PartitionedMetadata>, ValueError> {
		CatalogStore::find_ringbuffer_partition(txn, storage, partition)
	}

	#[instrument(name = "catalog::ringbuffer::find_partition_metadata", level = "trace", skip(self, txn))]
	pub fn find_partition_metadata(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		CatalogStore::find_partition_metadata(txn, ringbuffer, partitions)
	}

	#[instrument(name = "catalog::ringbuffer::save_partition_metadata", level = "trace", skip(self, txn))]
	pub fn save_partition_metadata(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		entries: &[(Option<Partition>, RingBufferMetadata)],
	) -> Result<(), ValueError> {
		CatalogStore::save_partition_metadata(txn, ringbuffer, entries)
	}

	#[instrument(name = "catalog::ringbuffer::remove_partition_metadata", level = "trace", skip(self, txn))]
	pub fn remove_partition_metadata(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		CatalogStore::remove_partition_metadata(txn, ringbuffer, partitions)
	}
}
