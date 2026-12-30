// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::{
	name::NameAllowed,
	queue::{QueueCatalog, QueueToCreate},
};
use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::interface::catalog::{
	id::{buffer::QueueId, object::NamespaceId},
	queue::Queue,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::catalog::CatalogImpl;

impl QueueCatalog for CatalogImpl {
	fn find_queue_shape(&self, txn: &mut Transaction<'_>, queue: &Queue) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::find_queue_shape(self, txn, queue)
	}

	fn queue_next_due_at(&self, txn: &mut Transaction<'_>, queue: &Queue) -> Result<Option<DateTime>, ValueError> {
		CatalogImpl::queue_next_due_at(self, txn, queue)
	}

	fn find_queue(&self, txn: &mut Transaction<'_>, id: QueueId) -> Result<Option<Queue>, ValueError> {
		CatalogImpl::find_queue(self, txn, id)
	}

	fn find_queue_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Queue>, ValueError> {
		CatalogImpl::find_queue_by_name(self, txn, namespace, name)
	}

	fn get_queue(&self, txn: &mut Transaction<'_>, id: QueueId) -> Result<Queue, ValueError> {
		CatalogImpl::get_queue(self, txn, id)
	}

	fn create_queue(&self, txn: &mut AdminTransaction, to_create: QueueToCreate) -> Result<Queue, ValueError> {
		CatalogImpl::create_queue(self, txn, to_create)
	}

	fn create_queue_allowing(
		&self,
		txn: &mut AdminTransaction,
		to_create: QueueToCreate,
		allowed: NameAllowed,
	) -> Result<Queue, ValueError> {
		CatalogImpl::create_queue_allowing(self, txn, to_create, allowed)
	}

	fn drop_queue(&self, txn: &mut AdminTransaction, queue: Queue) -> Result<(), ValueError> {
		CatalogImpl::drop_queue(self, txn, queue)
	}

	fn list_queues(&self, txn: &mut Transaction<'_>) -> Result<Vec<Queue>, ValueError> {
		CatalogImpl::list_queues(self, txn)
	}

	fn list_queues_in_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Queue>, ValueError> {
		CatalogImpl::list_queues_in_namespace(self, txn, namespace)
	}
}
