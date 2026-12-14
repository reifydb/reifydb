// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{operator::state::decode, pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	internal_err,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId},
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::{
	operator::state_access::{TypedBatch, batch},
	window::{
		accumulator::WindowAccumulator,
		engine::{
			KeyspaceFamily, WindowStateKey,
			tumbling::{TumblingEngine, WindowSlot},
		},
	},
};

pub struct Plain<A> {
	member: Option<OperatorId>,
	batch: Option<TypedBatch<WindowSlot<A>>>,
}

impl<A: WindowAccumulator> Plain<A> {
	fn open(&mut self, store: &mut dyn StateStore, slots: &[WindowStateKey]) -> Result<(), ValueError> {
		self.batch = Some(batch(store, slots)?);
		Ok(())
	}

	fn load(&self, slot: usize) -> Result<Option<WindowSlot<A>>, ValueError> {
		match &self.batch {
			Some(batch) => batch.value(slot),
			None => internal_err!(
				"slot {slot} of member {:?} was loaded outside an open slot batch",
				self.member
			),
		}
	}

	fn store(&mut self, slot: usize, window: &WindowSlot<A>) -> Result<(), ValueError> {
		match &mut self.batch {
			Some(batch) => batch.set(slot, window),
			None => internal_err!(
				"slot {slot} of member {:?} was stored outside an open slot batch",
				self.member
			),
		}
	}

	fn close(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		match self.batch.take() {
			Some(batch) => batch.commit(store),
			None => internal_err!("member {:?} closed a slot batch it never opened", self.member),
		}
	}

	fn forget(
		store: &mut dyn StateStore,
		family: KeyspaceFamily,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		let window_keyspace = family.keyspace(KeyspaceId::ACCUMULATOR, KeyspaceId::GUEST_ACCUMULATOR);
		let mut kept: Vec<(GroupId, RowNumber)> = Vec::new();
		for (key, row) in rows {
			if key.keyspace() != Some(window_keyspace) {
				continue;
			}
			let window: WindowSlot<A> = decode(row)?;
			if let (Some(group), Some(number)) = (key.group(), window.row) {
				kept.push((group, number));
			}
		}
		if !kept.is_empty() {
			store.set_row_numbers_for_groups(&kept)?;
		}
		let keys: Vec<GroupStateKey> = rows.iter().map(|(key, _)| key.clone()).collect();
		store.state_remove(&keys)
	}

	fn flush(&mut self, _store: &mut dyn StateStore) -> Result<(), ValueError> {
		match self.batch {
			Some(_) => internal_err!(
				"member {:?} left a slot batch open at the end of the call, so its slot writes were lost",
				self.member
			),
			None => Ok(()),
		}
	}
}

pub enum SlotHome<A> {
	Plain(Plain<A>),
}

impl<A> Default for SlotHome<A> {
	fn default() -> Self {
		SlotHome::Plain(Plain {
			member: None,
			batch: None,
		})
	}
}

impl<A: WindowAccumulator> SlotHome<A> {
	pub fn lend<G, S, T>(
		&mut self,
		member: OperatorId,
		engine: &mut TumblingEngine<G, S, A>,
		work: impl FnOnce(&mut TumblingEngine<G, S, A>) -> T,
	) -> T {
		self.seat(member);
		engine.swap_home(self);
		let out = work(engine);
		engine.swap_home(self);
		out
	}

	pub fn flush(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		match self {
			SlotHome::Plain(plain) => plain.flush(store),
		}
	}

	pub(crate) fn seat(&mut self, member: OperatorId) {
		match self {
			SlotHome::Plain(plain) => plain.member = Some(member),
		}
	}

	pub(crate) fn open(&mut self, store: &mut dyn StateStore, slots: &[WindowStateKey]) -> Result<(), ValueError> {
		match self {
			SlotHome::Plain(plain) => plain.open(store, slots),
		}
	}

	pub(crate) fn load(&self, slot: usize) -> Result<Option<WindowSlot<A>>, ValueError> {
		match self {
			SlotHome::Plain(plain) => plain.load(slot),
		}
	}

	pub(crate) fn store(&mut self, slot: usize, window: &WindowSlot<A>) -> Result<(), ValueError> {
		match self {
			SlotHome::Plain(plain) => plain.store(slot, window),
		}
	}

	pub(crate) fn close(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		match self {
			SlotHome::Plain(plain) => plain.close(store),
		}
	}

	pub(crate) fn forget(
		&mut self,
		store: &mut dyn StateStore,
		family: KeyspaceFamily,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		match self {
			SlotHome::Plain(_) => Plain::<A>::forget(store, family, rows),
		}
	}
}

#[cfg(test)]
mod tests;
