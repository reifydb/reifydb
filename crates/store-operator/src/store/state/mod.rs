// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod last;
mod read;
mod write;

use std::{
	mem::{Discriminant, discriminant},
	ops::Bound,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
#[cfg(reifydb_assertions)]
use reifydb_core::key::operator::keyspace::group_scoped_id;
use reifydb_core::{
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
		store::RowLimit,
	},
	key::{
		bound::TaggedKeyBoundRange,
		operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
	},
};
use reifydb_filter::adaptive::FilterMetrics;
use reifydb_wal::lsn::Lsn;

use crate::{
	error::StoreOperatorError,
	operator_queue::map::OperatorQueue,
	store::{OperatorStore, StandardOperatorStore},
	types::{BufferedRange, OperatorBatch, OperatorWrite, Scan},
};

pub const STATE_LAST_PAGE: usize = 64;

impl StandardOperatorStore {}

impl OperatorStore {
	pub fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
		lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.apply_batch_with_checkpoints(
				writes,
				checkpoints,
				checkpoint_deletes,
				forgets,
				lsn,
			),
		}
	}

	pub fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.drop_operator(operator),
		}
	}

	pub fn invalidate_group(&self, operator: OperatorId, group: GroupId) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.invalidate_group(operator, group),
		}
	}

	pub fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		match self {
			OperatorStore::Standard(store) => store.operator_queue_snapshot(operator, queue),
		}
	}

	pub fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		match self {
			OperatorStore::Standard(store) => store.operator_queue_has_wheel(operator),
		}
	}

	pub fn state_exists(&self, probes: &[(OperatorId, GroupStateKey)]) -> Result<Vec<bool>, StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.state_exists(probes),
		}
	}

	pub fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.stored_operators(),
		}
	}

	pub fn filter_metrics(&self) -> FilterMetrics {
		match self {
			OperatorStore::Standard(store) => store.filter_metrics(),
		}
	}

	pub fn state_get(
		&self,
		operator: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.state_get(operator, keys),
		}
	}

	pub fn group_pages(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		rows: RowLimit,
		keyspaces: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.group_pages(operator, groups, rows, keyspaces),
		}
	}

	pub fn state_range(
		&self,
		operator: OperatorId,
		group: GroupId,
		scan: Scan,
		limit: usize,
	) -> Result<BufferedRange, StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.state_range(operator, group, scan, limit),
		}
	}

	pub fn state_last_iter(&self, range: TaggedKeyBoundRange) -> StateLastIter<'_> {
		match self {
			OperatorStore::Standard(store) => store.state_last_iter(range),
		}
	}
}

#[cfg(reifydb_assertions)]
fn verify_group_scope(writes: &[OperatorWrite]) {
	for write in writes {
		let key = match write {
			OperatorWrite::Insert {
				key,
				..
			}
			| OperatorWrite::Replace {
				key,
				..
			}
			| OperatorWrite::Remove {
				key,
				..
			} => key,
		};
		let Some((group, keyspace, _)) = OperatorStateKey::decode_inner(key.as_slice()) else {
			continue;
		};
		if group == GroupId::ROOT {
			continue;
		}
		assert!(
			group_scoped_id(keyspace).unwrap_or(true),
			"{} is not group-scoped but was written at group {group}: the persistent tier rebuilds the \
			 key through the typed layout, so this row reads back stamped ROOT and collides with every \
			 other group holding the same suffix",
			keyspace.name()
		);
	}
}

fn operator_queue_target(key: &GroupStateKey) -> Option<(KeyspaceId, &[u8])> {
	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())?;
	if !keyspace.is_operator_queue() {
		return None;
	}
	assert!(
		group == GroupId::ROOT,
		"queue keyspace {} written outside the root group at group {group}; the queue store keys by suffix \
		 alone, so it would collide with the root entry",
		keyspace.name()
	);
	Some((keyspace, suffix))
}

enum PresenceProbe {
	Known(bool),
	Persistent,
}

fn run_of(write: &OperatorWrite) -> (OperatorId, Discriminant<OperatorWrite>) {
	let operator = match write {
		OperatorWrite::Insert {
			operator,
			..
		}
		| OperatorWrite::Replace {
			operator,
			..
		}
		| OperatorWrite::Remove {
			operator,
			..
		} => *operator,
	};
	(operator, discriminant(write))
}

fn posted_rows(run: &[OperatorWrite]) -> Vec<(&EncodedKey, &EncodedPodRow)> {
	run.iter()
		.filter_map(|write| match write {
			OperatorWrite::Insert {
				key,
				post,
				..
			}
			| OperatorWrite::Replace {
				key,
				post,
				..
			} => Some((key.as_encoded(), post)),
			OperatorWrite::Remove {
				..
			} => None,
		})
		.collect()
}

fn run_keys(run: &[OperatorWrite]) -> Vec<&EncodedKey> {
	run.iter()
		.map(|write| match write {
			OperatorWrite::Insert {
				key,
				..
			}
			| OperatorWrite::Replace {
				key,
				..
			}
			| OperatorWrite::Remove {
				key,
				..
			} => key.as_encoded(),
		})
		.collect()
}

pub(crate) fn buffered_rows(items: &[(GroupStateKey, Option<EncodedPodRow>)]) -> usize {
	items.iter().filter(|(_, entry)| entry.is_some()).count()
}

pub struct StateLastIter<'a> {
	store: &'a StandardOperatorStore,
	operator: OperatorId,
	start: Bound<EncodedKey>,
	buffer: Vec<(GroupStateKey, Option<EncodedPodRow>)>,
	buffer_index: usize,
	buffer_end: Bound<EncodedKey>,
	buffer_done: bool,
	stored: Vec<(EncodedKey, EncodedPodRow)>,
	stored_index: usize,
	stored_end: Bound<EncodedKey>,
	stored_done: bool,
	failed: bool,
}
