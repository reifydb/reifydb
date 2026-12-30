// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		id::{buffer::QueueId, object::NamespaceId},
		queue::Queue,
	},
	key::{any::TaggedKey, queue::QueueKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn list_queues(rx: &mut Transaction<'_>) -> Result<Vec<Queue>, ValueError> {
		let mut queue_ids: Vec<QueueId> = Vec::new();
		{
			let stream = rx.range(QueueKey::full_scan(), RangeScope::All, 1024)?;

			for entry in stream {
				let entry = entry?;
				if let TaggedKey::Queue(queue_key) = &entry.key {
					queue_ids.push(queue_key.queue);
				}
			}
		}

		let mut result = Vec::with_capacity(queue_ids.len());
		for queue_id in queue_ids {
			result.push(Self::get_queue(rx, queue_id)?);
		}

		Ok(result)
	}

	pub(crate) fn list_queues_in_namespace(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Queue>, ValueError> {
		Ok(Self::list_queues(rx)?.into_iter().filter(|queue| queue.namespace == namespace).collect())
	}
}

#[cfg(test)]
pub mod tests;
