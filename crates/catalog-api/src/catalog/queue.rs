// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::QueueId, object::NamespaceId},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		queue::{Queue, QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, datetime::DateTime, dictionary::DictionaryId},
};

use crate::catalog::name::{NameAllowed, QualifiedName};

#[derive(Debug, Clone)]
pub struct QueueColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct QueueToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<QueueColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub deduplicate: Option<QueueDeduplicate>,
	pub done: QueueDone,
	pub retry: QueueRetry,
	pub time: TimeSource,
}

impl QueueToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait QueueCatalog {
	fn find_queue_shape(&self, txn: &mut Transaction<'_>, queue: &Queue) -> Result<RegisteredRowShape, ValueError>;

	fn queue_next_due_at(&self, txn: &mut Transaction<'_>, queue: &Queue) -> Result<Option<DateTime>, ValueError>;

	fn find_queue(&self, txn: &mut Transaction<'_>, id: QueueId) -> Result<Option<Queue>, ValueError>;

	fn find_queue_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Queue>, ValueError>;

	fn get_queue(&self, txn: &mut Transaction<'_>, id: QueueId) -> Result<Queue, ValueError>;

	fn create_queue(&self, txn: &mut AdminTransaction, to_create: QueueToCreate) -> Result<Queue, ValueError>;

	fn create_queue_allowing(
		&self,
		txn: &mut AdminTransaction,
		to_create: QueueToCreate,
		allowed: NameAllowed,
	) -> Result<Queue, ValueError>;

	fn drop_queue(&self, txn: &mut AdminTransaction, queue: Queue) -> Result<(), ValueError>;

	fn list_queues(&self, txn: &mut Transaction<'_>) -> Result<Vec<Queue>, ValueError>;

	fn list_queues_in_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Queue>, ValueError>;
}
