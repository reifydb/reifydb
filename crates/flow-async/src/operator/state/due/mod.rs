// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{marker::PhantomData, ops::Bound, slice::from_ref};

use reifydb_codec::row::operator::state::{OperatorState, decode};
#[cfg(feature = "runtime")]
use reifydb_core::{
	internal_err,
	key::operator::keyspace::due::{CustomManagedDue, CustomManagedLatest, CustomManagedLatestKey},
};
use reifydb_core::{
	key::{
		operator::{
			keyspace::due::{
				CustomManagedDueKey, RollingAgeOut, RollingAgeOutKey, TumblingSeal, TumblingSealSuffix,
			},
			state::{GroupStateKey, OperatorStateKey, group::GroupId, group_key::GroupStateRange},
			traits::Keyspace,
		},
		typed::{BoundedKey, direction::Desc},
	},
	state::{
		timer::StateStore,
		typed::{SuffixBytes, typed_key},
	},
};
#[cfg(feature = "runtime")]
use reifydb_value::value::datetime::DateTime;
use reifydb_value::{error::ValueError, reifydb_assertions, util::hash::Hash128};
use tracing::instrument;

pub(crate) fn due_range<K: Keyspace>() -> GroupStateRange {
	GroupStateRange::Keyspace {
		group: GroupId::ROOT,
		keyspace: K::ID,
		start: Bound::Unbounded,
		end: Bound::Unbounded,
	}
}

pub(crate) fn rolling_age_out_key(threshold: u64, owner: Hash128) -> GroupStateKey {
	typed_key::<RollingAgeOut>(
		GroupId::ROOT,
		&RollingAgeOutKey {
			threshold: Desc(threshold),
			owner: Desc(owner),
		},
	)
}

pub(crate) fn tumbling_seal_key(threshold: u64, owner: Hash128, window_start: u64) -> GroupStateKey {
	typed_key::<TumblingSeal>(
		GroupId::ROOT,
		&TumblingSealSuffix {
			threshold: Desc(threshold),
			owner: Desc(owner),
			window_start: Desc(window_start),
		},
	)
}

#[cfg(feature = "runtime")]
pub(crate) fn managed_due_key(due: DateTime, group: GroupId) -> GroupStateKey {
	typed_key::<CustomManagedDue>(
		GroupId::ROOT,
		&CustomManagedDueKey {
			threshold: Desc(due.to_order()),
			group: Desc(group),
		},
	)
}

#[cfg(feature = "runtime")]
pub(crate) fn managed_due_group(key: &GroupStateKey) -> Result<GroupId, ValueError> {
	let Some((_, _, suffix)) = OperatorStateKey::decode_inner(key.as_bytes()) else {
		return internal_err!("a managed due key must decode");
	};
	let Some(due) = CustomManagedDueKey::from_suffix_bytes(suffix) else {
		return internal_err!("a managed due key must carry its group");
	};
	Ok(due.group.0)
}

#[cfg(feature = "runtime")]
pub(crate) fn managed_latest_key(group: GroupId) -> GroupStateKey {
	typed_key::<CustomManagedLatest>(
		GroupId::ROOT,
		&CustomManagedLatestKey {
			group: Desc(group),
		},
	)
}

pub(crate) trait DueSuffix: SuffixBytes {
	fn at_threshold(threshold: u64) -> Self;

	fn threshold(&self) -> u64;
}

impl DueSuffix for RollingAgeOutKey {
	fn at_threshold(threshold: u64) -> Self {
		Self {
			threshold: Desc(threshold),
			owner: BoundedKey::low(),
		}
	}

	fn threshold(&self) -> u64 {
		self.threshold.0
	}
}

impl DueSuffix for TumblingSealSuffix {
	fn at_threshold(threshold: u64) -> Self {
		Self {
			threshold: Desc(threshold),
			owner: BoundedKey::low(),
			window_start: BoundedKey::low(),
		}
	}

	fn threshold(&self) -> u64 {
		self.threshold.0
	}
}

impl DueSuffix for CustomManagedDueKey {
	fn at_threshold(threshold: u64) -> Self {
		Self {
			threshold: Desc(threshold),
			group: BoundedKey::low(),
		}
	}

	fn threshold(&self) -> u64 {
		self.threshold.0
	}
}

#[cfg(feature = "runtime")]
pub(crate) fn due_set<E: OperatorState>(
	store: &mut dyn StateStore,
	key: GroupStateKey,
	entry: E,
) -> Result<(), ValueError> {
	store.state_set(vec![(key, entry.encode_state()?)])
}

pub(crate) fn due_drop(store: &mut dyn StateStore, key: &GroupStateKey) -> Result<(), ValueError> {
	store.state_remove(from_ref(key))
}

#[cfg(feature = "runtime")]
pub(crate) fn due_get<E: OperatorState>(
	store: &mut dyn StateStore,
	key: &GroupStateKey,
) -> Result<Option<E>, ValueError> {
	match store.state_get(from_ref(key))?.pop().flatten() {
		Some(payload) => Ok(Some(decode::<E>(&payload)?)),
		None => Ok(None),
	}
}

#[cfg(reifydb_assertions)]
pub(crate) fn due_all<K, E>(store: &mut dyn StateStore) -> Result<Vec<E>, ValueError>
where
	K: Keyspace,
	K::Suffix: DueSuffix,
	E: OperatorState,
{
	let mut out = Vec::new();
	for (_, payload) in store.state_page(due_range::<K>(), None)? {
		out.push(decode::<E>(&payload)?);
	}
	Ok(out)
}

#[instrument(name = "flow::seal::due_entries", level = "trace", skip_all)]
pub(crate) fn due_entries<K, E>(
	store: &mut dyn StateStore,
	threshold: u64,
	earliest: Option<u64>,
	limit: usize,
) -> Result<Vec<(GroupStateKey, E)>, ValueError>
where
	K: Keyspace,
	K::Suffix: DueSuffix,
	E: OperatorState,
{
	due_entries_after::<K, E>(store, threshold, earliest, None, limit)
}

pub(crate) fn due_entries_after<K, E>(
	store: &mut dyn StateStore,
	threshold: u64,
	earliest: Option<u64>,
	after: Option<&GroupStateKey>,
	limit: usize,
) -> Result<Vec<(GroupStateKey, E)>, ValueError>
where
	K: Keyspace,
	K::Suffix: DueSuffix,
	E: OperatorState,
{
	let from = match after {
		Some(after) => Bound::Excluded(suffix_of(after).to_vec()),
		None => Bound::Included(K::Suffix::at_threshold(threshold).to_suffix_bytes()),
	};
	let until = earliest
		.filter(|earliest| *earliest > 0)
		.map(|earliest| K::Suffix::at_threshold(earliest - 1).to_suffix_bytes());
	let range = GroupStateRange::Keyspace {
		group: GroupId::ROOT,
		keyspace: K::ID,
		start: from,
		end: match until {
			Some(until) => Bound::Excluded(until),
			None => Bound::Unbounded,
		},
	};
	let mut out = Vec::with_capacity(limit.min(64));
	for (key, payload) in store.state_page(range, Some(limit))? {
		out.push((key, decode::<E>(&payload)?));
	}
	Ok(out)
}

#[instrument(name = "flow::seal::due_next", level = "trace", skip_all)]
pub(crate) fn due_next_above<K>(store: &mut dyn StateStore, threshold: u64) -> Result<Option<u64>, ValueError>
where
	K: Keyspace,
	K::Suffix: DueSuffix,
{
	let above = K::Suffix::at_threshold(threshold).to_suffix_bytes();
	let range = GroupStateRange::Keyspace {
		group: GroupId::ROOT,
		keyspace: K::ID,
		start: Bound::Unbounded,
		end: Bound::Excluded(above),
	};
	let Some((key, _)) = store.state_last(range)? else {
		return Ok(None);
	};
	let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_bytes()).expect("a due key must decode");
	Ok(K::Suffix::from_suffix_bytes(suffix).map(|suffix| suffix.threshold()))
}

#[instrument(name = "flow::seal::due_earliest", level = "trace", skip_all)]
pub(crate) fn due_earliest<K>(store: &mut dyn StateStore) -> Result<Option<u64>, ValueError>
where
	K: Keyspace,
	K::Suffix: DueSuffix,
{
	let Some((key, _)) = store.state_last(due_range::<K>())? else {
		return Ok(None);
	};
	let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_bytes()).expect("a due key must decode");
	Ok(K::Suffix::from_suffix_bytes(suffix).map(|suffix| suffix.threshold()))
}

fn suffix_of(key: &GroupStateKey) -> &[u8] {
	let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_bytes()).expect("a due key must decode");
	suffix
}

fn due_of<K>(key: &GroupStateKey) -> u64
where
	K: Keyspace,
	K::Suffix: DueSuffix,
{
	let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_bytes()).expect("due key must decode");
	K::Suffix::from_suffix_bytes(suffix)
		.expect("a due key must carry every column its keyspace declares")
		.threshold()
}

struct PendingScan {
	capped: bool,
	threshold: u64,
}

struct ScanResume {
	threshold: u64,
	after: GroupStateKey,
}

pub(crate) struct DueIndex<K: Keyspace>
where
	K::Suffix: DueSuffix,
{
	earliest: Option<u64>,
	inserted: Option<u64>,
	pending: Option<PendingScan>,
	resume: Option<ScanResume>,
	keyspace: PhantomData<K>,
}

impl<K: Keyspace> Default for DueIndex<K>
where
	K::Suffix: DueSuffix,
{
	fn default() -> Self {
		Self {
			earliest: None,
			inserted: None,
			pending: None,
			resume: None,
			keyspace: PhantomData,
		}
	}
}

impl<K: Keyspace> DueIndex<K>
where
	K::Suffix: DueSuffix,
{
	pub(crate) fn set<E: OperatorState>(
		&mut self,
		store: &mut dyn StateStore,
		rows: Vec<(GroupStateKey, E)>,
	) -> Result<(), ValueError> {
		let mut encoded = Vec::with_capacity(rows.len());
		for (key, entry) in rows {
			let due = due_of::<K>(&key);
			self.inserted = Some(self.inserted.map_or(due, |seen| seen.min(due)));
			self.earliest = self.earliest.map(|earliest| earliest.min(due));
			if self.resume.as_ref().is_some_and(|resume| key.as_bytes() <= resume.after.as_bytes()) {
				self.resume = None;
			}
			encoded.push((key, entry.encode_state()?));
		}
		store.state_set(encoded)
	}

	pub(crate) fn due<E: OperatorState>(
		&mut self,
		store: &mut dyn StateStore,
		threshold: u64,
		limit: usize,
	) -> Result<Vec<(GroupStateKey, E)>, ValueError> {
		self.pending = None;
		if self.earliest.is_some_and(|earliest| threshold < earliest) {
			return Ok(Vec::new());
		}
		self.inserted = None;
		let due = due_entries::<K, E>(store, threshold, self.earliest, limit)?;
		self.pending = Some(PendingScan {
			capped: due.len() >= limit,
			threshold,
		});
		Ok(due)
	}

	pub(crate) fn take_due<E: OperatorState>(
		&mut self,
		store: &mut dyn StateStore,
		threshold: u64,
		limit: usize,
	) -> Result<Vec<(GroupStateKey, E)>, ValueError> {
		self.pending = None;
		if self.earliest.is_some_and(|earliest| threshold < earliest) {
			return Ok(Vec::new());
		}
		self.inserted = None;
		let after =
			self.resume.take().filter(|resume| resume.threshold == threshold).map(|resume| resume.after);
		let due = due_entries_after::<K, E>(store, threshold, self.earliest, after.as_ref(), limit)?;
		let capped = due.len() >= limit;
		if !due.is_empty() {
			let keys: Vec<GroupStateKey> = due.iter().map(|(key, _)| key.clone()).collect();
			store.state_remove(&keys)?;
		}
		if capped && let Some((last, _)) = due.last() {
			self.resume = Some(ScanResume {
				threshold,
				after: last.clone(),
			});
		}
		self.pending = Some(PendingScan {
			capped,
			threshold,
		});
		Ok(due)
	}

	pub(crate) fn settle(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		let Some(scan) = self.pending.take() else {
			return Ok(());
		};
		if scan.capped {
			return Ok(());
		}
		let above = due_next_above::<K>(store, scan.threshold)?.unwrap_or(u64::MAX);
		let earliest = self.inserted.map_or(above, |seen| above.min(seen));
		reifydb_assertions! {
			let grounded = due_earliest::<K>(store)?.unwrap_or(u64::MAX);
			assert!(
				earliest <= grounded,
				"the pass drained through {} and settled the cached earliest at {earliest}, but the \
				 keyspace still holds a live row at {grounded}; a cached earliest above the earliest live \
				 threshold cuts that row out of every later due scan",
				scan.threshold
			);
		}
		self.earliest = Some(earliest);
		Ok(())
	}

	pub(crate) fn earliest(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		let earliest = match self.earliest {
			Some(known) if known > 0 => due_next_above::<K>(store, known - 1)?,
			_ => due_earliest::<K>(store)?,
		};
		self.earliest = Some(earliest.unwrap_or(u64::MAX));
		Ok(earliest)
	}
}

#[cfg(test)]
mod tests;
