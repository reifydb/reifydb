// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	mem::take,
	sync::Arc,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::operator::state::{OperatorState, decode},
};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	internal_err,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
	state::timer::{StateStore, sweep_order},
};
use reifydb_macro::operator_state;
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::{
	operator::{
		state::seal::coord::Coord,
		state_access::{TypedBatch, batch, set},
	},
	window::{
		accumulator::{TailShare, WindowAccumulator},
		engine::{
			KeyspaceFamily, WindowStateKey,
			tumbling::{
				WindowSlot,
				home::cell::stored::StoredCell,
				stage::{NoCarry, Stage},
			},
		},
	},
};

#[operator_state]
#[derive(Debug, Clone)]
pub struct Section<A, X = ()> {
	pub member: OperatorId,
	pub start: u64,
	pub slot: WindowSlot<A, X>,
}

#[operator_state]
#[derive(Debug, Clone)]
pub struct Cell<A, X = (), H = ()> {
	pub headers: H,
	pub sections: Vec<Section<A, X>>,
}

struct Held<A, X, H> {
	key: GroupStateKey,
	cell: Cell<A, X, H>,
	stored: bool,
	dirty: bool,
	settled: bool,
}

pub type Outlives = Arc<dyn Fn(OperatorId, u64) -> bool + Send + Sync>;

pub fn outlives<C>(longest: C::Span, sizes: Vec<(OperatorId, C::Span)>) -> Outlives
where
	C: Coord + 'static,
	C::Span: 'static,
{
	Arc::new(move |member, start| {
		let start = C::from_order(start);
		sizes.iter().any(|(sized, size)| {
			*sized == member && start.add_span(*size) > start.floor_to(longest).add_span(longest)
		})
	})
}

pub struct Cells<A, St: Stage = NoCarry> {
	family: KeyspaceFamily,
	longest: Option<OperatorId>,
	outlives: Option<Outlives>,
	seated: Option<OperatorId>,
	sealed_below: HashMap<OperatorId, u64>,
	index: HashMap<GroupStateKey, usize>,
	held: Vec<Held<A, St::Extra, St::Headers>>,
	slots: Vec<Place>,
	newest: HashMap<usize, u64>,
	rows: Option<TypedBatch<WindowSlot<A, St::Extra>>>,
	older: Vec<Option<WindowSlot<A, St::Extra>>>,
	evicted: Vec<(WindowStateKey, WindowSlot<A, St::Extra>)>,
	due: Vec<GroupId>,
}

#[derive(Clone, Copy)]
enum Place {
	Section(usize, u64),
	Row(usize),
}

pub(crate) fn cell_key(family: KeyspaceFamily, pair: Hash128, slot: &EncodedKey) -> GroupStateKey {
	OperatorStateKey::inner_encoded(
		GroupId::hashed(pair),
		family.keyspace(KeyspaceId::WINDOW_CELL, KeyspaceId::GUEST_WINDOW_CELL),
		family.suffix(slot),
	)
}

impl<A: WindowAccumulator, St: Stage> Cells<A, St> {
	pub(crate) fn new(family: KeyspaceFamily, longest: Option<OperatorId>) -> Self {
		Self {
			family,
			longest,
			outlives: None,
			seated: None,
			sealed_below: HashMap::new(),
			index: HashMap::new(),
			held: Vec::new(),
			slots: Vec::new(),
			newest: HashMap::new(),
			rows: None,
			older: Vec::new(),
			evicted: Vec::new(),
			due: Vec::new(),
		}
	}

	pub(crate) fn with_outlives(mut self, outlives: Option<Outlives>) -> Self {
		self.outlives = outlives;
		self
	}

	pub(crate) fn seat(&mut self, member: OperatorId) {
		self.seated = Some(member);
	}

	fn seated(&self) -> Result<OperatorId, ValueError> {
		match self.seated {
			Some(member) => Ok(member),
			None => internal_err!("a window cell was used before any member was seated on it"),
		}
	}

	pub(crate) fn preload<C: Coord>(
		&mut self,
		store: &mut dyn StateStore,
		pairs: impl IntoIterator<Item = (Hash128, EncodedKey)>,
	) -> Result<(), ValueError>
	where
		A: TailShare<C>,
	{
		let mut keys: Vec<GroupStateKey> = Vec::new();
		let mut asked: HashSet<GroupStateKey> = HashSet::new();
		for (pair, slot) in pairs {
			let key = cell_key(self.family, pair, &slot);
			if !self.index.contains_key(&key) && asked.insert(key.clone()) {
				keys.push(key);
			}
		}
		if keys.is_empty() {
			return Ok(());
		}
		let rows = store.state_get(&keys)?;
		if rows.len() != keys.len() {
			return internal_err!("a cell read answered {} rows for {} pairs", rows.len(), keys.len());
		}
		for (key, row) in keys.into_iter().zip(rows) {
			let (cell, stored) = match row {
				Some(row) => {
					(decode::<StoredCell<A, St::Extra, St::Headers>>(&row)?.into_cell::<C>(), true)
				}
				None => (
					Cell {
						headers: St::Headers::default(),
						sections: Vec::new(),
					},
					false,
				),
			};
			self.hold(key, cell, stored);
		}
		Ok(())
	}

	fn hold(&mut self, key: GroupStateKey, cell: Cell<A, St::Extra, St::Headers>, stored: bool) {
		self.index.insert(key.clone(), self.held.len());
		self.held.push(Held {
			key,
			cell,
			stored,
			dirty: false,
			settled: false,
		});
	}

	pub(crate) fn open(&mut self, store: &mut dyn StateStore, slots: &[WindowStateKey]) -> Result<(), ValueError> {
		let member = self.seated()?;
		self.slots.clear();
		self.newest.clear();
		let mut asked: Vec<(usize, u64)> = Vec::with_capacity(slots.len());
		let mut newest: BTreeMap<usize, (u64, usize)> = BTreeMap::new();
		for (index, slot) in slots.iter().enumerate() {
			let Some(start) = slot.group.window_id() else {
				return internal_err!(
					"member {} opened group {} in a window cell, which names no window",
					member.0,
					slot.group
				);
			};
			let key = cell_key(self.family, slot.group.partition(), &slot.slot);
			let Some(&held) = self.index.get(&key) else {
				return internal_err!(
					"member {} opened a window of group {} whose cell was never preloaded, so its \
					 slot can be neither read nor written",
					member.0,
					slot.group
				);
			};
			asked.push((held, start));
			let known = newest.entry(held).or_insert((start, index));
			known.0 = known.0.max(start);
		}
		let sealed_below = self.sealed_below.get(&member).copied();
		let mut moved: Vec<(WindowStateKey, WindowSlot<A, St::Extra>)> = Vec::new();
		for (held, (newest, index)) in newest.iter_mut() {
			let held = &mut self.held[*held];
			let Some(at) = held.cell.sections.iter().position(|section| section.member == member) else {
				continue;
			};
			let start = held.cell.sections[at].start;
			if start >= *newest {
				*newest = start;
				continue;
			}
			let section = held.cell.sections.swap_remove(at);
			held.dirty = true;
			if sealed_below.is_none_or(|below| section.start >= below) {
				let slot = &slots[*index];
				let group = GroupId::window(slot.group.partition(), section.start);
				St::list(&mut held.cell.headers, member, section.start);
				moved.push((WindowStateKey::new(slot.family, group, slot.slot.clone()), section.slot));
			}
		}
		let mut rows: Vec<WindowStateKey> = Vec::new();
		for (slot, (held, start)) in slots.iter().zip(asked) {
			match newest.get(&held) {
				Some((newest, _))
					if *newest == start
						&& !St::lists(&self.held[held].cell.headers, member, start) =>
				{
					self.newest.insert(held, start);
					self.slots.push(Place::Section(held, start));
				}
				_ => {
					self.slots.push(Place::Row(rows.len()));
					rows.push(slot.clone());
				}
			}
		}
		self.older.clear();
		if !rows.is_empty() {
			let mut read: TypedBatch<WindowSlot<A, St::Extra>> = batch(store, &rows)?;
			for row in 0..rows.len() {
				self.older.push(read.value(row)?);
			}
			for (row, key) in rows.iter().enumerate() {
				if let Some(at) = moved.iter().position(|(moved, _)| moved == key) {
					let (_, window) = moved.swap_remove(at);
					read.set(row, &window)?;
					self.older[row] = Some(window);
				}
			}
			self.rows = Some(read);
		}
		self.evicted.extend(moved);
		Ok(())
	}

	fn opened(&self, slot: usize) -> Result<(OperatorId, Place), ValueError> {
		let member = self.seated()?;
		match self.slots.get(slot) {
			Some(place) => Ok((member, *place)),
			None => internal_err!("slot {slot} of member {} was used outside an open slot batch", member.0),
		}
	}

	pub(crate) fn load(&self, slot: usize) -> Result<Option<WindowSlot<A, St::Extra>>, ValueError> {
		match self.opened(slot)? {
			(member, Place::Section(held, start)) => Ok(self.held[held]
				.cell
				.sections
				.iter()
				.find(|section| section.member == member && section.start == start)
				.map(|section| section.slot.clone())),
			(_, Place::Row(row)) => Ok(self.older[row].clone()),
		}
	}

	pub(crate) fn store(&mut self, slot: usize, window: &WindowSlot<A, St::Extra>) -> Result<(), ValueError> {
		self.put(slot, window.clone())
	}

	pub(crate) fn put(&mut self, slot: usize, window: WindowSlot<A, St::Extra>) -> Result<(), ValueError> {
		match self.opened(slot)? {
			(member, Place::Section(held, start)) => {
				let held = &mut self.held[held];
				held.dirty = true;
				match held.cell.sections.iter_mut().find(|section| section.member == member) {
					Some(section) => {
						section.start = start;
						section.slot = window;
					}
					None => held.cell.sections.push(Section {
						member,
						start,
						slot: window,
					}),
				}
				Ok(())
			}
			(member, Place::Row(row)) => {
				let Some(rows) = &mut self.rows else {
					return internal_err!(
						"member {} stored an older window outside an open slot batch",
						member.0
					);
				};
				rows.set(row, &window)?;
				self.older[row] = Some(window);
				Ok(())
			}
		}
	}

	pub(crate) fn remove(&mut self, slot: usize) -> Result<(), ValueError> {
		match self.opened(slot)? {
			(member, Place::Section(_, start)) => internal_err!(
				"member {} asked to remove window {start}, which is the newest window of its cell",
				member.0
			),
			(member, Place::Row(row)) => {
				let Some(rows) = &mut self.rows else {
					return internal_err!(
						"member {} removed an older window outside an open slot batch",
						member.0
					);
				};
				rows.remove(row);
				self.older[row] = None;
				Ok(())
			}
		}
	}

	pub(crate) fn close(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		self.slots.clear();
		self.newest.clear();
		self.older.clear();
		if let Some(rows) = self.rows.take() {
			rows.commit(store)?;
		}
		if !self.evicted.is_empty() {
			set(store, take(&mut self.evicted))?;
		}
		Ok(())
	}

	pub(crate) fn seal_member_below(&mut self, member: OperatorId, order: u64) {
		let known = self.sealed_below.entry(member).or_insert(order);
		*known = (*known).max(order);
	}

	pub(crate) fn seal_below(&mut self, order: u64) {
		if let Some(member) = self.seated {
			self.seal_member_below(member, order);
		}
	}

	pub(crate) fn sealed(&mut self, through: u64, windows: &[GroupId]) {
		self.seal_below(through.saturating_add(1));
		let Some(seated) = self.seated else {
			return;
		};
		let longest = self.longest == Some(seated);
		let outlives = self.outlives.as_ref();
		self.due.extend(windows
			.iter()
			.filter(|window| {
				longest || window
					.window_id()
					.is_some_and(|start| outlives.is_some_and(|outlives| outlives(seated, start)))
			})
			.map(|window| GroupId::hashed(window.partition())));
	}

	fn load_due<C: Coord>(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError>
	where
		A: TailShare<C>,
	{
		if self.due.is_empty() {
			return Ok(());
		}
		let keyspace = self.family.keyspace(KeyspaceId::WINDOW_CELL, KeyspaceId::GUEST_WINDOW_CELL);
		let swept = store.group_sweep(&sweep_order(&self.due), usize::MAX, KeyspaceMask::of([keyspace]))?;
		if !swept.complete {
			return internal_err!(
				"an unbounded sweep of {} sealed pairs stopped short, so the cells left behind would \
				 never be deleted",
				self.due.len()
			);
		}
		self.due.clear();
		for (key, row) in swept.rows {
			if !self.index.contains_key(&key) {
				let cell = decode::<StoredCell<A, St::Extra, St::Headers>>(&row)?.into_cell::<C>();
				self.hold(key, cell, true);
			}
		}
		Ok(())
	}

	pub(crate) fn flush<C: Coord>(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError>
	where
		A: TailShare<C>,
	{
		if !self.slots.is_empty() || !self.evicted.is_empty() {
			return internal_err!(
				"member {:?} left a slot batch open at the end of the call, so its slot writes were lost",
				self.seated
			);
		}
		self.load_due::<C>(store)?;
		let mut sets = Vec::new();
		let mut removes = Vec::new();
		for mut held in self.held.drain(..) {
			let before = held.cell.sections.len();
			let sealed_below = &self.sealed_below;
			for section in take(&mut held.cell.sections) {
				if sealed_below.get(&section.member).is_none_or(|below| section.start >= *below) {
					held.cell.sections.push(section);
				} else {
					St::fold_sealed(
						&mut held.cell.headers,
						section.member,
						section.start,
						&section.slot.extra,
					);
				}
			}
			if held.cell.sections.len() != before {
				held.dirty = true;
			}
			let mut empty = held.cell.sections.is_empty();
			if empty && held.dirty {
				St::trim(&mut held.cell.headers, sealed_below);
				empty = !St::lists_any(&held.cell.headers);
			}
			match (held.dirty, empty, held.stored) {
				(false, ..) | (true, true, false) => {}
				(true, true, true) => removes.push(held.key),
				(true, false, _) => sets.push((held.key, held.cell.into_stored::<C>().encode_state()?)),
			}
		}
		self.index.clear();
		self.sealed_below.clear();
		self.seated = None;
		if !sets.is_empty() {
			store.state_set(sets)?;
		}
		if !removes.is_empty() {
			store.state_remove(&removes)?;
		}
		Ok(())
	}
}

mod chain;
pub mod stored;
#[cfg(test)]
mod tests;
