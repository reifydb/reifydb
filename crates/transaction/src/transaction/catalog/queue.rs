// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackQueueChangeOperations,
	id::{buffer::QueueId, object::NamespaceId},
	queue::Queue,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalQueueChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackQueueChangeOperations for AdminTransaction {
	fn track_queue_created(&mut self, queue: Queue) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(queue),
			op: OperationType::Create,
		};
		self.changes.add_queue_change(change);
		Ok(())
	}

	fn track_queue_deleted(&mut self, queue: Queue) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(queue),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_queue_change(change);
		Ok(())
	}
}

impl TransactionalQueueChanges for AdminTransaction {
	fn find_queue(&self, id: QueueId) -> Option<&Queue> {
		self.changes.queue.find_latest(|queue| queue.id, id)
	}

	fn find_queue_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Queue> {
		self.changes.queue.find_latest(|queue| (queue.namespace, queue.name.as_str()), (namespace, name))
	}

	fn is_queue_deleted(&self, id: QueueId) -> bool {
		self.changes.queue.is_gone(|queue| queue.id, id)
	}

	fn is_queue_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.queue.is_gone(|queue| (queue.namespace, queue.name.as_str()), (namespace, name))
	}
}
