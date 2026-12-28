// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	delta::{Delta, SetPre},
	key::any::TaggedKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::error::ValueError;

use crate::{
	error::TransactionError,
	multi::{
		transaction::write::{MultiWriteTransaction, Phase},
		types::DeltaEntry,
	},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Merged {
	Set(EncodedBytes),
	Remove,
	Conflict,
}

pub type Merge = Arc<dyn Fn(Option<&EncodedBytes>) -> Result<Merged, ValueError> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct PendingMerge {
	pub(crate) base: Option<EncodedBytes>,
	pub(crate) changes: Vec<Merge>,
}

impl PendingMerge {
	pub(crate) fn apply(&self, newest: Option<&EncodedBytes>) -> Result<Merged, ValueError> {
		let mut row = newest.cloned();
		for change in &self.changes {
			row = match change(row.as_ref())? {
				Merged::Set(bytes) => Some(bytes),
				Merged::Remove => None,
				Merged::Conflict => return Ok(Merged::Conflict),
			};
		}
		Ok(row.map_or(Merged::Remove, Merged::Set))
	}
}

impl MultiWriteTransaction {
	pub fn merge(&mut self, ctx: &TransactionContext, entries: Vec<(TaggedKey, Merge)>) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if let Some(counters) = &self.counters {
			counters.get_call(entries.iter().map(|(key, _)| key.kind()));
			counters.set_call(entries.iter().map(|(key, _)| key.kind()));
		}
		let bases = self.load_merge_bases(ctx, &entries)?;
		for (key, change) in entries {
			self.merge_one(ctx, &bases, key, change)?;
		}
		Ok(())
	}

	fn load_merge_bases(
		&self,
		ctx: &TransactionContext,
		entries: &[(TaggedKey, Merge)],
	) -> Result<BTreeMap<TaggedKey, Option<EncodedBytes>>, ValueError> {
		let unread: Vec<TaggedKey> = entries
			.iter()
			.map(|(key, _)| key)
			.filter(|key| self.pending_writes.get(key).is_none())
			.collect::<BTreeSet<_>>()
			.into_iter()
			.cloned()
			.collect();
		if unread.is_empty() {
			return Ok(BTreeMap::new());
		}
		let found = self.engine.get(ctx, &unread, self.base_version())?;
		Ok(unread.into_iter().zip(found).map(|(key, row)| (key, row.map(|row| row.bytes))).collect())
	}

	fn merge_one(
		&mut self,
		ctx: &TransactionContext,
		bases: &BTreeMap<TaggedKey, Option<EncodedBytes>>,
		key: TaggedKey,
		change: Merge,
	) -> Result<(), ValueError> {
		let (base, current) = match self.pending_writes.get(&key) {
			Some(pending) => {
				(self.merges.get(&key).map(|merge| merge.base.clone()), pending.bytes().cloned())
			}
			None => (bases.get(&key).cloned(), bases.get(&key).cloned().flatten()),
		};
		let merged = change(current.as_ref())?;
		let Some(base) = base else {
			return match merged {
				Merged::Set(bytes) => self.set(vec![(key, bytes)]),
				Merged::Remove => self.remove(ctx, vec![(key, None)]),
				Merged::Conflict => Err(TransactionError::Conflict.into()),
			};
		};
		let delta = match merged {
			Merged::Set(bytes) => Delta::Set {
				key: key.clone(),
				bytes,
				pre: base.clone().map_or(SetPre::Absent, SetPre::Present),
			},
			Merged::Remove => match base.clone() {
				Some(pre) => Delta::remove_announced(key.clone(), pre),
				None => Delta::remove_silent(key.clone()),
			},
			Merged::Conflict => return Err(TransactionError::Conflict.into()),
		};
		let pending = DeltaEntry {
			delta,
			version: self.base_version(),
		};
		let size = self.pending_writes.estimate_size(&pending);
		self.admit(1, size)?;
		self.conflicts.mark_merge(&key);
		self.merges
			.entry(key)
			.or_insert_with(|| PendingMerge {
				base,
				changes: Vec::new(),
			})
			.changes
			.push(change);
		self.stage(pending);
		Ok(())
	}
}

#[cfg(test)]
mod tests;
