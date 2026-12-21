// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, registered::RegisteredRowShape};
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		change::CatalogTrackQueueChangeOperations,
		id::{buffer::QueueId, object::NamespaceId},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		queue::{Queue, QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry},
	},
	internal,
};
use reifydb_transaction::{
	change::TransactionalQueueChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, datetime::DateTime, dictionary::DictionaryId},
};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::{
		Catalog,
		name::{NameAllowed, QualifiedName},
	},
	error::NameKind,
	store::queue::create::{QueueColumnToCreate as StoreQueueColumnToCreate, QueueToCreate as StoreQueueToCreate},
	vtable::system::queue_stats::{earliest, partition_stats},
};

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

impl From<QueueColumnToCreate> for StoreQueueColumnToCreate {
	fn from(col: QueueColumnToCreate) -> Self {
		StoreQueueColumnToCreate {
			name: col.name,
			fragment: col.fragment,
			constraint: col.constraint,
			properties: col.properties,
			auto_increment: col.auto_increment,
			dictionary_id: col.dictionary_id,
		}
	}
}

impl From<QueueToCreate> for StoreQueueToCreate {
	fn from(to_create: QueueToCreate) -> Self {
		StoreQueueToCreate {
			name: to_create.name,
			namespace: to_create.namespace,
			columns: to_create.columns.into_iter().map(|c| c.into()).collect(),
			partition_by: to_create.partition_by,
			dispatch: to_create.dispatch,
			deduplicate: to_create.deduplicate,
			done: to_create.done,
			retry: to_create.retry,
			time: to_create.time,
		}
	}
}

impl Catalog {
	pub fn get_or_create_queue_shape(
		&self,
		txn: &mut Transaction<'_>,
		queue: &Queue,
	) -> Result<RegisteredRowShape, ValueError> {
		let fields = self.column_shape_fields(txn, &queue.columns)?;
		self.get_or_create_row_shape(txn, RowFamily::Queue, fields)
	}

	pub fn find_queue_shape(
		&self,
		txn: &mut Transaction<'_>,
		queue: &Queue,
	) -> Result<RegisteredRowShape, ValueError> {
		let fields = self.column_shape_fields(txn, &queue.columns)?;
		self.find_row_shape(txn, RowFamily::Queue, fields)
	}

	pub fn queue_next_due_at(
		&self,
		txn: &mut Transaction<'_>,
		queue: &Queue,
	) -> Result<Option<DateTime>, ValueError> {
		Ok(partition_stats(txn, queue)?.into_iter().fold(None, |due, stats| earliest(due, stats.oldest_due_at)))
	}

	#[instrument(name = "catalog::queue::find", level = "trace", skip(self, txn))]
	pub fn find_queue(&self, txn: &mut Transaction<'_>, id: QueueId) -> Result<Option<Queue>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(queue) = self.cache.find_queue_at(id, cmd.version()) {
					return Ok(Some(queue));
				}
				if let Some(queue) = CatalogStore::find_queue(&mut Transaction::Command(&mut *cmd), id)?
				{
					warn!("Queue {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(queue));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(queue) = TransactionalQueueChanges::find_queue(admin, id) {
					return Ok(Some(queue.clone()));
				}
				if TransactionalQueueChanges::is_queue_deleted(admin, id) {
					return Ok(None);
				}
				if let Some(queue) = self.cache.find_queue_at(id, admin.version()) {
					return Ok(Some(queue));
				}
				if let Some(queue) = CatalogStore::find_queue(&mut Transaction::Admin(&mut *admin), id)?
				{
					warn!("Queue {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(queue));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(queue) = self.cache.find_queue_at(id, qry.version()) {
					return Ok(Some(queue));
				}
				if let Some(queue) = CatalogStore::find_queue(&mut Transaction::Query(&mut *qry), id)? {
					warn!("Queue {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(queue));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(queue) = TransactionalQueueChanges::find_queue(t.inner, id) {
					return Ok(Some(queue.clone()));
				}
				if TransactionalQueueChanges::is_queue_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(queue) =
					CatalogStore::find_queue(&mut Transaction::Admin(&mut *t.inner), id)?
				{
					return Ok(Some(queue));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::queue::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_queue_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Queue>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(queue) = self.cache.find_queue_by_name_at(namespace, name, cmd.version()) {
					return Ok(Some(queue));
				}
				if let Some(queue) = CatalogStore::find_queue_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					name,
				)? {
					warn!(
						"Queue '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(queue));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(queue) =
					TransactionalQueueChanges::find_queue_by_name(admin, namespace, name)
				{
					return Ok(Some(queue.clone()));
				}
				if TransactionalQueueChanges::is_queue_deleted_by_name(admin, namespace, name) {
					return Ok(None);
				}
				if let Some(queue) = self.cache.find_queue_by_name_at(namespace, name, admin.version())
				{
					return Ok(Some(queue));
				}
				if let Some(queue) = CatalogStore::find_queue_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					name,
				)? {
					warn!(
						"Queue '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(queue));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(queue) = self.cache.find_queue_by_name_at(namespace, name, qry.version()) {
					return Ok(Some(queue));
				}
				if let Some(queue) = CatalogStore::find_queue_by_name(
					&mut Transaction::Query(&mut *qry),
					namespace,
					name,
				)? {
					warn!(
						"Queue '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(queue));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(queue) =
					TransactionalQueueChanges::find_queue_by_name(t.inner, namespace, name)
				{
					return Ok(Some(queue.clone()));
				}
				if TransactionalQueueChanges::is_queue_deleted_by_name(t.inner, namespace, name) {
					return Ok(None);
				}
				if let Some(queue) = CatalogStore::find_queue_by_name(
					&mut Transaction::Admin(&mut *t.inner),
					namespace,
					name,
				)? {
					return Ok(Some(queue));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::queue::get", level = "trace", skip(self, txn))]
	pub fn get_queue(&self, txn: &mut Transaction<'_>, id: QueueId) -> Result<Queue, ValueError> {
		self.find_queue(txn, id)?.ok_or_else(|| {
			error!(internal!(
				"Queue with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				id
			))
		})
	}

	#[instrument(name = "catalog::queue::create", level = "info", skip(self, txn, to_create))]
	pub fn create_queue(&self, txn: &mut AdminTransaction, to_create: QueueToCreate) -> Result<Queue, ValueError> {
		self.create_queue_allowing(txn, to_create, NameAllowed::default())
	}

	#[instrument(name = "catalog::queue::create_allowing", level = "info", skip(self, txn, to_create))]
	pub fn create_queue_allowing(
		&self,
		txn: &mut AdminTransaction,
		to_create: QueueToCreate,
		allowed: NameAllowed,
	) -> Result<Queue, ValueError> {
		self.reject_name_taken_allowing(
			&mut Transaction::Admin(&mut *txn),
			to_create.qualified(),
			NameKind::Queue,
			allowed,
		)?;
		let queue = CatalogStore::create_queue(txn, to_create.into())?;
		txn.track_queue_created(queue.clone())?;

		self.get_or_create_queue_shape(&mut Transaction::Admin(&mut *txn), &queue)?;

		Ok(queue)
	}

	#[instrument(name = "catalog::queue::drop", level = "info", skip(self, txn))]
	pub fn drop_queue(&self, txn: &mut AdminTransaction, queue: Queue) -> Result<(), ValueError> {
		CatalogStore::drop_queue(txn, queue.id)?;
		txn.track_queue_deleted(queue)?;
		Ok(())
	}

	#[instrument(name = "catalog::queue::list", level = "trace", skip(self, txn))]
	pub fn list_queues(&self, txn: &mut Transaction<'_>) -> Result<Vec<Queue>, ValueError> {
		CatalogStore::list_queues(txn)
	}

	#[instrument(name = "catalog::queue::list_in_namespace", level = "trace", skip(self, txn))]
	pub fn list_queues_in_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Queue>, ValueError> {
		CatalogStore::list_queues_in_namespace(txn, namespace)
	}
}
