// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_engine::engine::StandardEngine;
use reifydb_model::{
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::{buffer::QueueId, object::ViewId},
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		any::TaggedKey, bound::TaggedKeyBoundRange, catalog::object::ViewKey, partition::PartitionKey,
		queue::QueueKey, ringbuffer::RingBufferMetadataKey,
	},
	return_internal_error,
};
use reifydb_store_operator::{
	api::{Checkpoints, StateRead, StateWrite},
	error::StoreOperatorError,
	store::OperatorStore,
};
use reifydb_transaction::{multi::RangeScope, transaction::command::CommandTransaction};
use reifydb_value::{error::ValueError, reifydb_assertions, value::identity::IdentityId};

pub(crate) fn remove_view_keys(
	txn: &mut CommandTransaction,
	view: ViewId,
	queue: Option<QueueId>,
) -> Result<usize, ValueError> {
	let mut stream =
		txn.range(RingBufferMetadataKey::full_scan_for_storage(StorageId::View(view)), RangeScope::All, 1024)?;
	let mut ring_keys = Vec::new();
	for entry in stream.by_ref() {
		let TaggedKey::RingBufferMetadata(key) = entry?.key else {
			return_internal_error!(
				"ring buffer metadata scan yielded a key that is not a RingBufferMetadataKey"
			);
		};
		ring_keys.push(key);
	}
	drop(stream);
	let mut removed = ring_keys.len();
	for key in ring_keys {
		txn.remove(vec![(key.clone().into(), None)])?;
	}

	let mut stream = txn.range(PartitionKey::full_scan(ObjectId::View(view)), RangeScope::All, 1024)?;
	let mut view_keys = Vec::new();
	for entry in stream.by_ref() {
		let TaggedKey::Partition(key) = entry?.key else {
			return_internal_error!("partition scan yielded a key that is not a PartitionKey");
		};
		view_keys.push(key);
	}
	drop(stream);
	removed += view_keys.len();
	for key in view_keys {
		txn.remove(vec![(key.clone().into(), None)])?;
	}
	if let Some(queue) = queue {
		let mut stream = txn.range(PartitionKey::full_scan(ObjectId::Queue(queue)), RangeScope::All, 1024)?;
		let mut queue_keys = Vec::new();
		for entry in stream.by_ref() {
			let TaggedKey::Partition(key) = entry?.key else {
				return_internal_error!("partition scan yielded a key that is not a PartitionKey");
			};
			queue_keys.push(key);
		}
		drop(stream);
		removed += queue_keys.len();
		for key in queue_keys {
			txn.remove(vec![(key.clone().into(), None)])?;
		}
	}

	reifydb_assertions! {
		let mut leftover = txn.range(
			reifydb_model::key::series::SeriesPartitionMetadataKey::full_scan(StorageId::View(view)),
			RangeScope::All,
			1,
		)?;
		assert!(
			leftover.next().is_none(),
			"dropped view {} still has series partition metadata",
			view.0
		);
		drop(leftover);
	}

	Ok(removed)
}

pub(crate) fn remove_orphan_view_keys(engine: &StandardEngine) -> Result<(), ValueError> {
	let mut txn = engine.begin_command(IdentityId::system())?;

	let mut views: BTreeSet<ViewId> = BTreeSet::new();
	let mut queues: BTreeSet<QueueId> = BTreeSet::new();
	let mut stream = txn.range(TaggedKeyBoundRange::kind(RingBufferMetadataKey::TAG), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		if let TaggedKey::RingBufferMetadata(key) = entry?.key
			&& let StorageId::View(view) = key.storage
		{
			views.insert(view);
		}
	}
	drop(stream);
	let mut stream = txn.range(TaggedKeyBoundRange::kind(PartitionKey::TAG), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		if let TaggedKey::Partition(key) = entry?.key {
			match key.object {
				ObjectId::View(view) => {
					views.insert(view);
				}
				ObjectId::Queue(queue) => {
					queues.insert(queue);
				}
				_ => {}
			}
		}
	}
	drop(stream);

	let mut removed = 0;
	for view in views {
		if txn.get(&[ViewKey::new(view).into()])?.pop().flatten().is_none() {
			removed += remove_view_keys(&mut txn, view, None)?;
		}
	}
	for queue in queues {
		if txn.get(&[QueueKey::new(queue).into()])?.pop().flatten().is_none() {
			let mut stream =
				txn.range(PartitionKey::full_scan(ObjectId::Queue(queue)), RangeScope::All, 1024)?;
			let mut queue_keys = Vec::new();
			for entry in stream.by_ref() {
				let TaggedKey::Partition(key) = entry?.key else {
					return_internal_error!(
						"partition scan yielded a key that is not a PartitionKey"
					);
				};
				queue_keys.push(key);
			}
			drop(stream);
			removed += queue_keys.len();
			for key in queue_keys {
				txn.remove(vec![(key.clone().into(), None)])?;
			}
		}
	}

	if removed == 0 {
		txn.rollback()?;
	} else {
		txn.commit()?;
	}
	Ok(())
}

pub(crate) fn remove_orphan_operators(
	operators: &OperatorStore,
	owned: &BTreeSet<OperatorId>,
) -> Result<(), StoreOperatorError> {
	for operator in operators.stored_operators()? {
		if owned.contains(&operator) {
			continue;
		}
		operators.drop_operator(operator)?;
	}
	Ok(())
}

pub(crate) fn remove_orphan_checkpoints(
	operators: &OperatorStore,
	known: &BTreeSet<FlowId>,
) -> Result<(), StoreOperatorError> {
	for flow_id in operators.checkpoint_list()? {
		if known.contains(&flow_id) {
			continue;
		}
		operators.checkpoint_remove(flow_id)?;
	}
	Ok(())
}
