// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	ops::Bound,
	slice::from_ref,
};

use reifydb_codec::{
	key::encode_u64_asc,
	row::operator::state::{OperatorState, decode},
};
use reifydb_core::{
	internal_err,
	key::operator::state::{
		GroupStateKey, KeyspaceId,
		group::GroupId,
		group_key::{GroupStateRange, IntoGroupStateKey},
	},
	state::timer::StateStore,
};
use reifydb_value::error::ValueError;

use crate::{
	operator::state_access::get_classified,
	window::{
		accumulator::WindowAccumulator,
		engine::{
			PaneKey,
			daba::{DabaPanes, Merge},
			pane::RollingPane,
		},
	},
};

pub(crate) struct Panes<'s, A> {
	store: &'s mut dyn StateStore,
	group: GroupId,
	stored: Option<(u64, u64)>,
	overlay: BTreeMap<u64, Option<RollingPane<A>>>,
	loaded: BTreeSet<u64>,
}

pub(crate) fn pane_range(group: GroupId, start: Bound<u64>, end: Bound<u64>) -> GroupStateRange {
	let bytes = |bound: Bound<u64>| bound.map(|pane| encode_u64_asc(pane).to_vec());
	GroupStateRange::Keyspace {
		group,
		keyspace: KeyspaceId::ROLLING_PANE,
		start: bytes(start),
		end: bytes(end),
	}
}

pub(crate) fn pane_of(key: &GroupStateKey) -> Result<u64, ValueError> {
	match PaneKey::decode(key) {
		Some((_, pane)) => Ok(pane),
		None => internal_err!("a rolling pane row carries no pane order"),
	}
}

fn misses(start: Bound<u64>, end: Bound<u64>, oldest: u64, newest: u64) -> bool {
	let before = match end {
		Bound::Included(end) => end < oldest,
		Bound::Excluded(end) => end <= oldest,
		Bound::Unbounded => false,
	};
	let after = match start {
		Bound::Included(start) => start > newest,
		Bound::Excluded(start) => start >= newest,
		Bound::Unbounded => false,
	};
	before || after
}

fn is_ordered(start: Bound<u64>, end: Bound<u64>) -> bool {
	match (start, end) {
		(Bound::Included(s), Bound::Included(e)) => s <= e,
		(Bound::Included(s), Bound::Excluded(e)) | (Bound::Excluded(s), Bound::Included(e)) => s < e,
		(Bound::Excluded(s), Bound::Excluded(e)) => s.saturating_add(1) < e,
		_ => true,
	}
}

impl<'s, A> Panes<'s, A>
where
	A: WindowAccumulator,
	RollingPane<A>: OperatorState,
{
	pub(crate) fn new(store: &'s mut dyn StateStore, group: GroupId, stored: Option<(u64, u64)>) -> Self {
		Self {
			store,
			group,
			stored,
			overlay: BTreeMap::new(),
			loaded: BTreeSet::new(),
		}
	}

	pub(crate) fn get(&mut self, pane: u64) -> Result<Option<RollingPane<A>>, ValueError> {
		if let Some(row) = self.overlay.get(&pane) {
			return Ok(row.clone());
		}
		let row = get_classified::<_, RollingPane<A>>(self.store, from_ref(&PaneKey::new(self.group, pane)))?
			.remove(0);
		if row.is_some() {
			self.loaded.insert(pane);
		}
		Ok(row)
	}

	pub(crate) fn put(&mut self, pane: u64, row: Option<RollingPane<A>>) {
		self.overlay.insert(pane, row);
	}

	pub(crate) fn scan(
		&mut self,
		start: Bound<u64>,
		end: Bound<u64>,
	) -> Result<BTreeMap<u64, RollingPane<A>>, ValueError> {
		let mut out = BTreeMap::new();
		if !is_ordered(start, end) {
			return Ok(out);
		}
		let stored = match self.stored {
			Some((oldest, newest)) if misses(start, end, oldest, newest) => Vec::new(),
			_ => self.store.state_page(pane_range(self.group, start, end), None)?,
		};
		for (key, row) in stored {
			let pane = pane_of(&key)?;
			if self.overlay.contains_key(&pane) {
				continue;
			}
			self.store.state_classify(&key, Some(row.byte_size()));
			self.loaded.insert(pane);
			out.insert(pane, decode::<RollingPane<A>>(&row)?);
		}
		for (pane, row) in self.overlay.range((start, end)) {
			if let Some(row) = row {
				out.insert(*pane, row.clone());
			}
		}
		Ok(out)
	}

	pub(crate) fn first(&mut self) -> Result<Option<u64>, ValueError> {
		let deleted = self.overlay.values().filter(|row| row.is_none()).count();
		let mut stored = None;
		for (key, _) in self
			.store
			.state_page(pane_range(self.group, Bound::Unbounded, Bound::Unbounded), Some(deleted + 1))?
		{
			let pane = pane_of(&key)?;
			if !matches!(self.overlay.get(&pane), Some(None)) {
				stored = Some(pane);
				break;
			}
		}
		let staged = self.overlay.iter().find(|(_, row)| row.is_some()).map(|(pane, _)| *pane);
		Ok(match (stored, staged) {
			(Some(stored), Some(staged)) => Some(stored.min(staged)),
			(stored, staged) => stored.or(staged),
		})
	}

	#[cfg(reifydb_assertions)]
	pub(crate) fn staged(&self) -> impl Iterator<Item = u64> + '_ {
		self.overlay.iter().filter(|(_, row)| row.is_some()).map(|(pane, _)| *pane)
	}

	pub(crate) fn flush(self) -> Result<&'s mut dyn StateStore, ValueError> {
		let Self {
			store,
			group,
			stored: _,
			overlay,
			loaded,
		} = self;
		let mut sets = Vec::new();
		let mut removes = Vec::new();
		for (pane, row) in overlay {
			let key = (&PaneKey::new(group, pane)).into_group_state_key();
			match row {
				Some(row) => {
					if !loaded.contains(&pane) {
						store.state_classify(&key, None);
					}
					sets.push((key, row.encode_state()?));
				}
				None if loaded.contains(&pane) => removes.push(key),
				None => {}
			}
		}
		if !sets.is_empty() {
			store.state_set(sets)?;
		}
		if !removes.is_empty() {
			store.state_remove(&removes)?;
		}
		Ok(store)
	}
}

impl<A> DabaPanes<A> for Panes<'_, A>
where
	A: WindowAccumulator,
	RollingPane<A>: OperatorState,
{
	fn value(&mut self, merge: Merge<A>, pane: u64) -> Result<A, ValueError> {
		match self.get(pane)? {
			Some(mut row) => {
				(merge.compact)(&mut row.pane);
				Ok(row.pane)
			}
			None => internal_err!("the rolling queue names pane {pane}, which holds no row"),
		}
	}

	fn partial(&mut self, pane: u64) -> Result<A, ValueError> {
		match self.get(pane)?.and_then(|row| row.partial) {
			Some(partial) => Ok(partial),
			None => internal_err!(
				"the rolling queue reads a partial of pane {pane} that was never converted"
			),
		}
	}

	fn set_partial(&mut self, merge: Merge<A>, pane: u64, partial: A) -> Result<(), ValueError> {
		let Some(mut row) = self.get(pane)? else {
			return internal_err!("the rolling queue converts pane {pane}, which holds no row");
		};
		(merge.compact)(&mut row.pane);
		row.partial = Some(partial);
		self.put(pane, Some(row));
		Ok(())
	}

	fn last_below(&mut self, from: u64, below: u64) -> Result<Option<u64>, ValueError> {
		if below <= from {
			return Ok(None);
		}
		let staged =
			self.overlay.range(from..below).rev().find(|(_, row)| row.is_some()).map(|(pane, _)| *pane);
		let mut bound = below;
		let stored = loop {
			if bound <= from {
				break None;
			}
			match self.store.state_last(pane_range(
				self.group,
				Bound::Included(from),
				Bound::Excluded(bound),
			))? {
				None => break None,
				Some((key, _)) => {
					let pane = pane_of(&key)?;
					if matches!(self.overlay.get(&pane), Some(None)) {
						bound = pane;
					} else {
						break Some(pane);
					}
				}
			}
		};
		Ok(staged.max(stored))
	}
}
