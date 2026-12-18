// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::{
	operator::state::{OperatorState, decode},
	pod::EncodedPodRow,
};
use reifydb_core::{
	internal_err,
	key::{
		operator::{
			keyspace::due::{
				ForgetAtFlush, ForgetAtFlushKey, ForgetBatch, ForgetBatchKey, encode_forget_at_flush,
			},
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Desc,
	},
	state::{
		timer::StateStore,
		typed::{TypedStateStore, typed_key},
	},
};
use reifydb_value::{error::ValueError, reifydb_assertions};

use super::{DrainSource, Forgetter, IdentityForgetPass, drain_groups_from, enqueue};

const GROUPS_PER_BATCH: usize = 512;

const ROWS_PER_SEALED_GROUP: usize = 2;

pub fn enqueue_batches(store: &mut dyn StateStore, groups: &[GroupId]) -> Result<(), ValueError> {
	reifydb_assertions! {
		for group in groups {
			assert!(
				!group.is_root(),
				"group id 0 is the root group; forgetting it would delete the forget pass queue, the due indexes and the seal ledger"
			);
		}
	}
	let mut rows = Vec::new();
	for chunk in groups.chunks(GROUPS_PER_BATCH) {
		let members: Vec<GroupId> = chunk.iter().filter(|group| !group.is_root()).copied().collect();
		let Some(head) = members.first() else {
			continue;
		};
		rows.push((batch_key(*head), batch_bytes(&members).encode_state()?));
	}
	if rows.is_empty() {
		return Ok(());
	}
	store.state_set(rows)
}

pub fn enqueue_forgotten(store: &mut dyn StateStore, groups: &[GroupId]) -> Result<(), ValueError> {
	let named: Vec<GroupId> = groups.iter().filter(|group| !group.is_root()).copied().collect();
	let rows: Vec<(GroupStateKey, EncodedPodRow)> = named
		.chunks(GROUPS_PER_BATCH)
		.map(|chunk| {
			let key = typed_key::<ForgetAtFlush>(
				GroupId::ROOT,
				&ForgetAtFlushKey {
					group: Desc(chunk[0]),
				},
			);
			(key, EncodedPodRow::new(&encode_forget_at_flush(chunk)))
		})
		.collect();
	if rows.is_empty() {
		return Ok(());
	}
	store.state_set(rows)
}

fn batch_key(head: GroupId) -> GroupStateKey {
	typed_key::<ForgetBatch>(
		GroupId::ROOT,
		&ForgetBatchKey {
			group: Desc(head),
		},
	)
}

fn batch_bytes(groups: &[GroupId]) -> Vec<u8> {
	groups.iter().flat_map(|group| group.as_bytes().iter().copied()).collect()
}

fn batch_groups(row: &EncodedPodRow) -> Result<Vec<GroupId>, ValueError> {
	let bytes: Vec<u8> = decode(row)?;
	if bytes.len() % GroupId::WIDTH != 0 {
		return internal_err!(
			"a forget batch holds {} bytes, not a whole number of {} byte group ids",
			bytes.len(),
			GroupId::WIDTH
		);
	}
	Ok(bytes.chunks_exact(GroupId::WIDTH)
		.map(|chunk| {
			let mut id = [0u8; GroupId::WIDTH];
			id.copy_from_slice(chunk);
			GroupId::from_bytes(id)
		})
		.collect())
}

pub(crate) fn drain_batches<R>(
	store: &mut dyn IdentityForgetPass,
	forgetter: &mut R,
	budget: usize,
) -> Result<(usize, bool), ValueError>
where
	R: Forgetter,
{
	let mut freed = 0usize;
	loop {
		let Some((suffix, row)) =
			store.state_scan_in::<ForgetBatch>(GroupId::ROOT, Bound::Unbounded, Some(1))?.pop()
		else {
			return Ok((freed, false));
		};
		let remaining = budget.saturating_sub(freed);
		if remaining == 0 {
			return Ok((freed, true));
		}
		let groups = batch_groups(&row)?;
		let take = (remaining / ROWS_PER_SEALED_GROUP).max(1).min(groups.len());
		let (now, rest) = groups.split_at(take);
		let key = batch_key(suffix.group.0);
		let source = DrainSource::Batch {
			spent: rest.is_empty().then(|| key.clone()),
		};
		let outcome = drain_groups_from(store, now, forgetter, remaining, source)?;
		freed = freed.saturating_add(outcome.freed);
		if !outcome.still_queued.is_empty() {
			enqueue(store, &outcome.still_queued)?;
		}
		if !rest.is_empty() {
			store.state_set(vec![(key, batch_bytes(rest).encode_state()?)])?;
		}
	}
}
