// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::queue_deduplication::EncodedQueueDeduplicationRow;
use reifydb_model::{
	interface::catalog::{id::buffer::QueueId, queue::decode_queue_deduplication},
	key::{any::TaggedKey, bound::TaggedKeyBoundRange, queue::QueueDeduplicationKey},
	return_internal_error,
};
use reifydb_transaction_api::multi::RangeScope;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use crate::{engine::LifecycleEngine, queue::expire::QueueExpireTask};

impl<E: LifecycleEngine> QueueExpireTask<E> {
	pub(crate) fn sweep_deduplication(
		&mut self,
		queue: QueueId,
		now: DateTime,
		limit: usize,
	) -> Result<(u64, bool), ValueError> {
		let range = QueueDeduplicationKey::full_scan(queue).resume_after(self.dedup_cursor.get(&queue));

		let expired = self.expired_deduplication_keys(range, now, limit)?;
		let drained = expired.scanned < limit;

		if drained {
			self.dedup_cursor.remove(&queue);
		} else if let Some(last) = expired.last {
			self.dedup_cursor.insert(queue, last);
		}

		if expired.keys.is_empty() {
			return Ok((0, drained));
		}

		let mut txn = self.engine.begin_command(IdentityId::system())?;
		for key in &expired.keys {
			txn.remove(vec![(key.clone().into(), None)])?;
		}
		txn.commit()?;

		Ok((expired.keys.len() as u64, drained))
	}

	fn expired_deduplication_keys(
		&self,
		range: TaggedKeyBoundRange,
		now: DateTime,
		limit: usize,
	) -> Result<ExpiredDeduplication, ValueError> {
		let query_txn = self.engine.begin_query(IdentityId::system())?;
		let stream = query_txn.range(range, RangeScope::All, limit);

		let mut out = ExpiredDeduplication::default();
		for entry in stream {
			let entry = entry?;
			if out.scanned >= limit {
				break;
			}
			out.scanned += 1;
			out.last = Some(entry.key.clone());

			let Some((_, expires_at)) =
				decode_queue_deduplication(EncodedQueueDeduplicationRow::view(&entry.bytes))
			else {
				return_internal_error!(
					"queue deduplication record is {} bytes wide and does not decode",
					entry.bytes.len()
				)
			};
			if expires_at <= now {
				let TaggedKey::QueueDeduplication(key) = entry.key else {
					return_internal_error!(
						"queue deduplication scan yielded a key that is not a QueueDeduplicationKey"
					)
				};
				out.keys.push(key);
			}
		}

		Ok(out)
	}
}

#[derive(Default)]
struct ExpiredDeduplication {
	keys: Vec<QueueDeduplicationKey>,
	last: Option<TaggedKey>,
	scanned: usize,
}
