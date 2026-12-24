// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod batch;

use std::{collections::HashMap, ops::Bound, slice::from_ref};

use batch::drain_batches;
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	internal_err,
	key::{
		operator::{
			keyspace::due::ForgetPassQueueKey,
			state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
		},
		typed::direction::Desc,
	},
	state::{
		operator_queue::OperatorQueueEntry,
		timer::{GroupSweep, StateStore, sweep_order},
		typed::SuffixBytes,
	},
};
use reifydb_value::{count::Count, error::ValueError, reifydb_assertions};

use crate::operator::state::forget_pass_outcome::ForgetPassOutcome;

pub trait Forgetter {
	fn forget(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError>;
}

pub trait IdentityForgetPass: StateStore {
	fn forget_identities(&mut self, groups: &[GroupId], limit: usize)
	-> Result<Vec<ForgetPassOutcome>, ValueError>;

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError>;

	fn group_sweep_identity(
		&mut self,
		_groups: &[GroupId],
		_limit: usize,
	) -> Result<Option<GroupSweep>, ValueError> {
		Ok(None)
	}
}

pub struct StoreForgetter;

impl Forgetter for StoreForgetter {
	fn forget(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		let keys: Vec<GroupStateKey> = rows.iter().map(|(key, _)| key.clone()).collect();
		store.state_remove(&keys)
	}
}

pub fn queue_key(group: GroupId) -> EncodedKey {
	EncodedKey::new(
		ForgetPassQueueKey {
			group: Desc(group),
		}
		.to_suffix_bytes(),
	)
}

pub(crate) fn queued_group(key: &EncodedKey) -> Result<GroupId, ValueError> {
	let Some(suffix) = ForgetPassQueueKey::from_suffix_bytes(key.as_slice()) else {
		return internal_err!("a forget pass queue key of {} bytes does not decode", key.len());
	};
	Ok(suffix.group.0)
}

pub fn enqueue(store: &mut dyn StateStore, groups: &[GroupId]) -> Result<(), ValueError> {
	reifydb_assertions! {
		for group in groups {
			assert!(
				!group.is_root(),
				"group id 0 is the root group; forgetting it would delete the forget pass queue, the due indexes and the seal ledger"
			);
		}
	}
	let rows: Vec<OperatorQueueEntry> = groups
		.iter()
		.filter(|group| !group.is_root())
		.map(|group| (queue_key(*group), EncodedPodRow::new(&[])))
		.collect();
	if rows.is_empty() {
		return Ok(());
	}
	store.operator_queue_push(KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, rows)
}

pub fn dequeue(store: &mut dyn StateStore, groups: &[GroupId]) -> Result<(), ValueError> {
	if groups.is_empty() {
		return Ok(());
	}
	let keys: Vec<EncodedKey> = groups.iter().map(|group| queue_key(*group)).collect();
	store.operator_queue_remove(KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, &keys)
}

pub struct Queued {
	pub groups: Vec<GroupId>,
	pub more: bool,
}

pub struct DrainOutcome {
	pub freed: usize,
	pub still_queued: Vec<GroupId>,
	pub more: bool,
}

impl DrainOutcome {
	pub fn queue_is_empty(&self) -> bool {
		self.still_queued.is_empty() && !self.more
	}
}

pub fn queued(store: &mut dyn StateStore, limit: usize) -> Result<Queued, ValueError> {
	let page = store.operator_queue_peek(
		KeyspaceId::OPERATOR_QUEUE_FORGET_PASS,
		Bound::Unbounded,
		limit.saturating_add(1),
	)?;
	let more = page.len() > limit;
	let mut groups = Vec::with_capacity(page.len().min(limit));
	for (key, _) in page.into_iter().take(limit) {
		groups.push(queued_group(&key)?);
	}
	Ok(Queued {
		groups,
		more,
	})
}

pub struct GroupDrain {
	pub freed: usize,
	pub still_queued: bool,
}

#[derive(Default)]
struct GroupScan {
	data: Vec<(GroupStateKey, EncodedPodRow)>,
}

fn bucket(rows: Vec<(GroupStateKey, EncodedPodRow)>) -> (HashMap<GroupId, GroupScan>, Option<GroupId>) {
	let mut buckets: HashMap<GroupId, GroupScan> = HashMap::new();
	let mut last = None;
	for (key, row) in rows {
		let Some((group, _, _)) = OperatorStateKey::decode_inner(key.as_encoded().as_bytes()) else {
			continue;
		};
		last = Some(group);
		buckets.entry(group).or_default().data.push((key, row));
	}
	(buckets, last)
}

fn scan_group(store: &mut dyn StateStore, group: GroupId, budget: usize) -> Result<Option<GroupScan>, ValueError> {
	let swept = store.group_sweep(&[group], budget, KeyspaceMask::data())?;
	if !swept.complete {
		return Ok(None);
	}
	Ok(Some(GroupScan {
		data: swept.rows,
	}))
}

pub fn drain_group<R>(
	store: &mut dyn IdentityForgetPass,
	group: GroupId,
	forgetter: &mut R,
	budget: usize,
) -> Result<GroupDrain, ValueError>
where
	R: Forgetter,
{
	let Some(scan) = scan_group(store, group, budget)? else {
		return drain_group_scanning(store, group, forgetter, budget);
	};
	forget_scanned(store, group, scan, forgetter, budget)
}

fn forget_scanned<R>(
	store: &mut dyn IdentityForgetPass,
	group: GroupId,
	scan: GroupScan,
	forgetter: &mut R,
	budget: usize,
) -> Result<GroupDrain, ValueError>
where
	R: Forgetter,
{
	reifydb_assertions! {
		assert!(
			!group.is_root(),
			"group id 0 is the root group; forgetting it would delete the forget pass queue, the due indexes and the seal ledger"
		);
	}
	if group.is_root() {
		dequeue(store, from_ref(&group))?;
		return Ok(GroupDrain {
			freed: 0,
			still_queued: false,
		});
	}
	store.remove_root_siblings(&scan.data)?;
	forgetter.forget(store, &scan.data)?;
	reifydb_assertions! {
		let leftover = store.group_sweep(&[group], usize::MAX, KeyspaceMask::data())?.rows.len();
		assert!(
			leftover == 0,
			"group {} still holds {leftover} data rows in its own partition; forgetting its dictionary \
			 entry now would orphan them behind a group id nothing can resolve again",
			group
		);
	}
	let freed = scan.data.len();
	if freed >= budget {
		return Ok(GroupDrain {
			freed,
			still_queued: true,
		});
	}
	let outcome = store.forget_identities(from_ref(&group), budget - freed)?.remove(0);
	let freed = freed + outcome.removed.as_u64() as usize;
	if outcome.more {
		return Ok(GroupDrain {
			freed,
			still_queued: true,
		});
	}
	dequeue(store, from_ref(&group))?;
	Ok(GroupDrain {
		freed,
		still_queued: false,
	})
}

fn drain_group_scanning<R>(
	store: &mut dyn IdentityForgetPass,
	group: GroupId,
	forgetter: &mut R,
	budget: usize,
) -> Result<GroupDrain, ValueError>
where
	R: Forgetter,
{
	let freed = forget_group(store, group, forgetter, budget)?;
	if freed >= budget {
		return Ok(GroupDrain {
			freed,
			still_queued: true,
		});
	}
	let outcome = store.forget_identities(from_ref(&group), budget - freed)?.remove(0);
	let freed = freed + outcome.removed.as_u64() as usize;
	if outcome.more {
		return Ok(GroupDrain {
			freed,
			still_queued: true,
		});
	}
	dequeue(store, from_ref(&group))?;
	Ok(GroupDrain {
		freed,
		still_queued: false,
	})
}

pub fn drain<R>(
	store: &mut dyn IdentityForgetPass,
	forgetter: &mut R,
	budget: usize,
) -> Result<DrainOutcome, ValueError>
where
	R: Forgetter,
{
	let (batch_freed, batches_left) = drain_batches(store, forgetter, budget)?;
	let budget = budget.saturating_sub(batch_freed);
	if batches_left || budget == 0 {
		return Ok(DrainOutcome {
			freed: batch_freed,
			still_queued: Vec::new(),
			more: true,
		});
	}
	let scan = queued(store, budget)?;
	let mut outcome = match scan.groups.is_empty() {
		true => DrainOutcome {
			freed: 0,
			still_queued: Vec::new(),
			more: false,
		},
		false => drain_groups(store, &scan.groups, forgetter, budget)?,
	};
	outcome.freed = outcome.freed.saturating_add(batch_freed);
	outcome.more = scan.more;
	Ok(outcome)
}

pub fn drain_groups<R>(
	store: &mut dyn IdentityForgetPass,
	groups: &[GroupId],
	forgetter: &mut R,
	budget: usize,
) -> Result<DrainOutcome, ValueError>
where
	R: Forgetter,
{
	drain_groups_from(store, groups, forgetter, budget, DrainSource::Queue)
}

enum DrainSource {
	Queue,
	Batch {
		spent: Option<EncodedKey>,
	},
}

fn drain_groups_from<R>(
	store: &mut dyn IdentityForgetPass,
	groups: &[GroupId],
	forgetter: &mut R,
	budget: usize,
	source: DrainSource,
) -> Result<DrainOutcome, ValueError>
where
	R: Forgetter,
{
	let ordered = sweep_order(groups);
	let sweep = store.group_sweep(&ordered, budget, KeyspaceMask::data())?;
	let (mut buckets, last) = bucket(sweep.rows);
	let cut = match sweep.complete {
		true => None,
		false => last,
	};

	let mut planned: Vec<(GroupId, usize)> = Vec::new();
	let mut doomed: Vec<(GroupStateKey, EncodedPodRow)> = Vec::new();
	let mut pending = ordered.into_iter();
	let mut cut_group = None;
	for group in pending.by_ref() {
		if cut == Some(group) {
			cut_group = Some(group);
			break;
		}
		let scan = buckets.remove(&group).unwrap_or_default();
		reifydb_assertions! {
			assert!(
				!group.is_root(),
				"group id 0 is the root group; forgetting it would delete the forget pass queue, the due indexes and the seal ledger"
			);
		}
		if group.is_root() {
			planned.push((group, 0));
			continue;
		}
		planned.push((group, scan.data.len()));
		doomed.extend(scan.data);
	}

	if !doomed.is_empty() {
		store.remove_root_siblings(&doomed)?;
		forgetter.forget(store, &doomed)?;
	}
	let mut spent = 0usize;
	let mut still_queued: Vec<GroupId> = Vec::new();
	let mut forgetting: Vec<GroupId> = Vec::new();
	let mut finished: Vec<GroupId> = Vec::new();
	for (group, freed) in planned {
		if group.is_root() {
			if matches!(source, DrainSource::Queue) {
				finished.push(group);
			}
			continue;
		}
		reifydb_assertions! {
			let leftover = store.group_sweep(&[group], usize::MAX, KeyspaceMask::data())?.rows.len();
			assert!(
				leftover == 0,
				"group {} still holds {leftover} data rows in its own partition; forgetting its dictionary \
				 entry now would orphan them behind a group id nothing can resolve again",
				group
			);
		}
		spent += freed;
		forgetting.push(group);
	}
	let available = budget.saturating_sub(spent);
	if available == 0 {
		still_queued.extend(forgetting);
	} else if !forgetting.is_empty() {
		let identities =
			store.group_sweep_identity(&forgetting, available)?.filter(|identity| identity.complete);
		let outcomes = match identities {
			Some(identity) => {
				let identity = identity.rows;
				let mut counts: HashMap<GroupId, u64> = HashMap::new();
				let mut keys: Vec<GroupStateKey> = Vec::with_capacity(identity.len());
				for (key, _) in identity {
					let Some(group) = key.group() else {
						return internal_err!("a swept identity key does not name its group");
					};
					*counts.entry(group).or_default() += 1;
					keys.push(key);
				}
				if !keys.is_empty() {
					store.state_remove(&keys)?;
				}
				forgetting
					.iter()
					.map(|group| ForgetPassOutcome {
						removed: Count::new(counts.get(group).copied().unwrap_or(0)),
						more: false,
					})
					.collect()
			}
			None => store.forget_identities(&forgetting, available)?,
		};
		for (group, outcome) in forgetting.into_iter().zip(outcomes) {
			spent += outcome.removed.as_u64() as usize;
			match outcome.more {
				true => still_queued.push(group),
				false if matches!(source, DrainSource::Queue) => finished.push(group),
				false => {}
			}
		}
	}
	dequeue(store, &finished)?;
	if let DrainSource::Batch {
		spent: Some(spent),
	} = source
	{
		store.operator_queue_remove(KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH, from_ref(&spent))?;
	}

	if let Some(group) = cut_group {
		match spent {
			0 => {
				let outcome = drain_group_scanning(store, group, forgetter, budget)?;
				spent += outcome.freed;
				if outcome.still_queued {
					still_queued.push(group);
				}
			}
			_ => still_queued.push(group),
		}
		still_queued.extend(pending);
	}
	Ok(DrainOutcome {
		freed: spent,
		still_queued,
		more: false,
	})
}

pub fn forget_group<R>(
	store: &mut dyn StateStore,
	group: GroupId,
	forgetter: &mut R,
	budget: usize,
) -> Result<usize, ValueError>
where
	R: Forgetter,
{
	reifydb_assertions! {
		assert!(
			!group.is_root(),
			"group id 0 is the root group; forgetting it would delete the forget pass queue, the due indexes and the seal ledger"
		);
	}
	if group.is_root() {
		return Ok(0);
	}
	let doomed = store.group_sweep(&[group], budget, KeyspaceMask::data())?.rows;
	store.remove_root_siblings(&doomed)?;
	forgetter.forget(store, &doomed)?;
	Ok(doomed.len())
}

#[cfg(test)]
mod tests;
