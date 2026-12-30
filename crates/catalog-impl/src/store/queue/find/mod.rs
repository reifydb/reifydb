// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, shape::id::RowShapeId};
use reifydb_model::{
	interface::catalog::{
		id::{buffer::QueueId, object::NamespaceId},
		queue::{Queue, QueueDone, QueueRetry},
	},
	key::{namespace::NamespaceQueueKey, queue::QueueKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::queue::{
		decode_queue_time,
		shape::{decode_deduplicate, decode_dispatch, decode_partition_by, queue, queue_namespace},
	},
};

impl CatalogStore {
	pub(crate) fn find_queue(rx: &mut Transaction<'_>, queue_id: QueueId) -> Result<Option<Queue>, ValueError> {
		let Some(multi) = rx.get(&[QueueKey::new(queue_id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::from(multi.bytes);
		let id = QueueId(queue::get_id(&bytes));
		let namespace = NamespaceId(queue::get_namespace(&bytes));
		let name = queue::get_name(&bytes).to_string();

		let done = QueueDone {
			ttl: queue::try_get_done_ttl(&bytes),
		};
		let retry = QueueRetry {
			attempts: queue::get_retry_attempts(&bytes),
			backoff: queue::get_retry_backoff(&bytes),
		};
		Ok(Some(Queue {
			id,
			namespace,
			name,
			columns: Self::list_columns(rx, id)?,
			partition_by: decode_partition_by(&bytes)?,
			dispatch: decode_dispatch(&bytes),
			done,
			retry,
			deduplicate: decode_deduplicate(&bytes),
			time: decode_queue_time(&bytes)?,
			row_shape: RowShapeId(queue::get_row_shape(&bytes)),
		}))
	}

	pub(crate) fn find_queue_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Queue>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceQueueKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_queue = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let queue_name = queue_namespace::get_name(bytes);
			if name == queue_name {
				found_queue = Some(QueueId(queue_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(queue_id) = found_queue else {
			return Ok(None);
		};

		Ok(Some(Self::get_queue(rx, queue_id)?))
	}
}

#[cfg(test)]
pub mod tests;
