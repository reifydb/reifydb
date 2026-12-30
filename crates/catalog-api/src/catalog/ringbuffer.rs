// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::RingBufferId, column::ColumnId, durability::Durability, object::NamespaceId},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		ringbuffer::{PartitionedMetadata, RingBuffer, RingBufferMetadata},
		storage::StorageId,
	},
	ring::RingChange,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, partition::Partition},
};

use crate::catalog::name::QualifiedName;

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

impl RingBufferToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait RingbufferCatalog {
	fn find_ringbuffer_shape(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
	) -> Result<RegisteredRowShape, ValueError>;

	fn find_ringbuffer(
		&self,
		txn: &mut Transaction<'_>,
		id: RingBufferId,
	) -> Result<Option<RingBuffer>, ValueError>;

	fn find_ringbuffer_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<RingBuffer>, ValueError>;

	fn get_ringbuffer(&self, txn: &mut Transaction<'_>, id: RingBufferId) -> Result<RingBuffer, ValueError>;

	fn create_ringbuffer(
		&self,
		txn: &mut AdminTransaction,
		to_create: RingBufferToCreate,
	) -> Result<RingBuffer, ValueError>;

	fn create_ringbuffer_with_id(
		&self,
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		to_create: RingBufferToCreate,
		column_ids: &[ColumnId],
	) -> Result<RingBuffer, ValueError>;

	fn drop_ringbuffer(&self, txn: &mut AdminTransaction, ringbuffer: RingBuffer) -> Result<(), ValueError>;

	fn list_ringbuffers(&self, txn: &mut Transaction<'_>) -> Result<Vec<RingBuffer>, ValueError>;

	fn list_ringbuffer_partitions(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Vec<PartitionedMetadata>, ValueError>;

	fn find_ringbuffer_partition(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
		partition: Partition,
	) -> Result<Option<PartitionedMetadata>, ValueError>;

	fn find_partition_metadata_untracked(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError>;

	fn merge_ring_metadata(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		changes: Vec<(Option<Partition>, RingChange)>,
	) -> Result<(), ValueError>;
}
