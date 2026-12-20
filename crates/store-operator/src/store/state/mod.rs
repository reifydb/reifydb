// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod last;
mod read;
pub(crate) mod write;

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
#[cfg(reifydb_assertions)]
use reifydb_core::key::operator::keyspace::group_scoped_id;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
};

use crate::store::layers::StateLayers;
#[cfg(reifydb_assertions)]
use crate::types::OperatorWrite;

pub const STATE_LAST_PAGE: usize = 64;

#[cfg(reifydb_assertions)]
pub(crate) fn verify_group_scope(writes: &[OperatorWrite]) {
	for write in writes {
		let key = write.key();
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

pub(crate) fn operator_queue_target(key: &GroupStateKey) -> Option<(KeyspaceId, &[u8])> {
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

pub(crate) enum PresenceProbe {
	Known(bool),
	Persistent,
}

pub(crate) fn buffered_rows(items: &[(GroupStateKey, Option<EncodedPodRow>)]) -> usize {
	items.iter().filter(|(_, entry)| entry.is_some()).count()
}

pub struct StateLastIter<'a> {
	layers: StateLayers<'a>,
	operator: OperatorId,
	start: Bound<EncodedKey>,
	end: Bound<EncodedKey>,
	last: Option<EncodedKey>,
	stored_epoch: Option<u64>,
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
