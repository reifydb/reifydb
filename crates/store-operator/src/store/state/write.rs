// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;
#[cfg(reifydb_assertions)]
use std::collections::BTreeMap;

#[cfg(reifydb_assertions)]
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{interface::catalog::flow::OperatorId, key::operator::state::KeyspaceId};
use reifydb_store_api::operator::types::{BufferedState, OperatorWrite};

#[cfg(reifydb_assertions)]
use crate::store::layers::StateLayers;
use crate::{operator_queue::OperatorQueueStore, store::state::operator_queue_target};

#[cfg(reifydb_assertions)]
impl StateLayers<'_> {
	pub(crate) fn verify_classification(&self, writes: &[OperatorWrite]) {
		let mut overlay: BTreeMap<(OperatorId, EncodedKey), bool> = BTreeMap::new();
		for write in writes {
			let (operator, key, claimed, exists) = match write {
				OperatorWrite::Insert {
					operator,
					key,
					..
				} => (*operator, key, Some(false), true),
				OperatorWrite::Replace {
					operator,
					key,
					..
				} => (*operator, key, Some(true), true),
				OperatorWrite::Remove {
					operator,
					key,
				} => (*operator, key, None, false),
			};
			let slot = (operator, key.as_encoded().clone());
			if let Some(claimed) = claimed {
				let observed = match overlay.get(&slot) {
					Some(pending) => *pending,
					None => match operator_queue_target(key) {
						Some((queue, suffix)) => self.queues.contains(operator, queue, suffix),
						None => self.layered_pre_image(operator, key.as_encoded()).is_some(),
					},
				};
				assert_eq!(
					claimed, observed,
					"operator {} classified a write against a pre-image the store does not hold; an \
					 insert over a stored row lets a later remove skip its tombstone, so the row \
					 comes back",
					operator.0
				);
			}
			overlay.insert(slot, exists);
		}
	}

	fn layered_pre_image(&self, operator: OperatorId, key: &EncodedKey) -> Option<EncodedPodRow> {
		match self.lookup(operator, &[key]).pop() {
			Some(BufferedState::Row(row)) => Some(row),
			Some(BufferedState::Tombstone | BufferedState::Dropped) => None,
			Some(BufferedState::Absent) | None => self
				.durable_get(operator, key)
				.expect("operator durable read failed while verifying write classification"),
		}
	}
}

pub(crate) struct OperatorQueueWrite<'a> {
	operator: OperatorId,
	queue: KeyspaceId,
	key: &'a [u8],
	post: Option<&'a EncodedPodRow>,
}

pub(crate) fn apply_operator_queue_writes(queues: &OperatorQueueStore, writes: &[OperatorQueueWrite<'_>]) {
	for write in writes {
		match write.post {
			Some(post) => queues.push(write.operator, write.queue, write.key, post.clone()),
			None => {
				queues.remove(write.operator, write.queue, write.key);
			}
		}
	}
}

pub(crate) fn split_operator_queue_writes(
	writes: &[OperatorWrite],
) -> (Cow<'_, [OperatorWrite]>, Vec<OperatorQueueWrite<'_>>) {
	let mut queued = Vec::new();
	let mut state = Vec::new();
	for write in writes {
		let (operator, key, post) = match write {
			OperatorWrite::Insert {
				operator,
				key,
				post,
			}
			| OperatorWrite::Replace {
				operator,
				key,
				post,
			} => (*operator, key, Some(post)),
			OperatorWrite::Remove {
				operator,
				key,
			} => (*operator, key, None),
		};
		match operator_queue_target(key) {
			Some((queue, key)) => queued.push(OperatorQueueWrite {
				operator,
				queue,
				key,
				post,
			}),
			None => state.push(write),
		}
	}
	if queued.is_empty() {
		return (Cow::Borrowed(writes), queued);
	}
	(Cow::Owned(state.into_iter().cloned().collect()), queued)
}
