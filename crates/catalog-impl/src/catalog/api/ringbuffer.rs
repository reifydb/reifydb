// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::ringbuffer::{RingBufferToCreate, RingbufferCatalog};
use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	interface::catalog::{
		id::{buffer::RingBufferId, column::ColumnId, object::NamespaceId},
		ringbuffer::{PartitionedMetadata, RingBuffer, RingBufferMetadata},
		storage::StorageId,
	},
	ring::RingChange,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::catalog::CatalogImpl;

impl RingbufferCatalog for CatalogImpl {
	fn find_ringbuffer_shape(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
	) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::find_ringbuffer_shape(self, txn, ringbuffer)
	}

	fn find_ringbuffer(
		&self,
		txn: &mut Transaction<'_>,
		id: RingBufferId,
	) -> Result<Option<RingBuffer>, ValueError> {
		CatalogImpl::find_ringbuffer(self, txn, id)
	}

	fn find_ringbuffer_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<RingBuffer>, ValueError> {
		CatalogImpl::find_ringbuffer_by_name(self, txn, namespace, name)
	}

	fn get_ringbuffer(&self, txn: &mut Transaction<'_>, id: RingBufferId) -> Result<RingBuffer, ValueError> {
		CatalogImpl::get_ringbuffer(self, txn, id)
	}

	fn create_ringbuffer(
		&self,
		txn: &mut AdminTransaction,
		to_create: RingBufferToCreate,
	) -> Result<RingBuffer, ValueError> {
		CatalogImpl::create_ringbuffer(self, txn, to_create)
	}

	fn create_ringbuffer_with_id(
		&self,
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		to_create: RingBufferToCreate,
		column_ids: &[ColumnId],
	) -> Result<RingBuffer, ValueError> {
		CatalogImpl::create_ringbuffer_with_id(self, txn, ringbuffer_id, to_create, column_ids)
	}

	fn drop_ringbuffer(&self, txn: &mut AdminTransaction, ringbuffer: RingBuffer) -> Result<(), ValueError> {
		CatalogImpl::drop_ringbuffer(self, txn, ringbuffer)
	}

	fn list_ringbuffers(&self, txn: &mut Transaction<'_>) -> Result<Vec<RingBuffer>, ValueError> {
		CatalogImpl::list_ringbuffers(self, txn)
	}

	fn list_ringbuffer_partitions(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Vec<PartitionedMetadata>, ValueError> {
		CatalogImpl::list_ringbuffer_partitions(self, txn, storage)
	}

	fn find_ringbuffer_partition(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
		partition: Partition,
	) -> Result<Option<PartitionedMetadata>, ValueError> {
		CatalogImpl::find_ringbuffer_partition(self, txn, storage, partition)
	}

	fn find_partition_metadata_untracked(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		CatalogImpl::find_partition_metadata_untracked(self, txn, ringbuffer, partitions)
	}

	fn merge_ring_metadata(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		changes: Vec<(Option<Partition>, RingChange)>,
	) -> Result<(), ValueError> {
		CatalogImpl::merge_ring_metadata(self, txn, ringbuffer, changes)
	}
}
