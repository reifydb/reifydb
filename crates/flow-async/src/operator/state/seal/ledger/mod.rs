// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::row::operator::state::{OperatorState, decode};
use reifydb_macro::operator_state;
use reifydb_model::{
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
	metrics::heap::HeapSize,
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{operator::state::seal::rule::SealedThrough, timer::Timer};

#[operator_state]
#[derive(Clone, Default)]
pub struct SealLedgerState {
	pub sealed_through: u64,
	pub forget_pass_armed: Option<u64>,
}

impl HeapSize for SealLedgerState {
	fn heap_size(&self) -> usize {
		0
	}
}

pub fn seal_ledger_key() -> GroupStateKey {
	OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::SEAL_LEDGER, vec![])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct FiredAt(DateTime);

impl FiredAt {
	pub fn of(timer: &Timer) -> Self {
		Self(timer.due)
	}

	pub fn at(self) -> DateTime {
		self.0
	}
}

pub struct SealLedger;

impl SealLedger {
	pub fn advance(store: &mut dyn StateStore, fired: FiredAt) -> Result<SealedThrough, ValueError> {
		Self::advance_state(store, fired).map(|state| SealedThrough::from_order(state.sealed_through))
	}

	pub fn advance_state(store: &mut dyn StateStore, fired: FiredAt) -> Result<SealLedgerState, ValueError> {
		let fired_order = fired.at().to_order();
		let mut state = Self::read(store)?.unwrap_or_default();
		if fired_order <= state.sealed_through {
			return Ok(state);
		}
		state.sealed_through = fired_order;
		Self::write(store, &state)?;
		Ok(state)
	}

	pub fn observe(store: &mut dyn StateStore, order: u64) -> Result<u64, ValueError> {
		let mut state = Self::read(store)?.unwrap_or_default();
		if order <= state.sealed_through {
			return Ok(state.sealed_through);
		}
		state.sealed_through = order;
		Self::write(store, &state)?;
		Ok(order)
	}

	pub fn read_order(store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		Ok(Self::read(store)?.map(|state| state.sealed_through))
	}

	pub fn record_forget_pass(
		store: &mut dyn StateStore,
		mut state: SealLedgerState,
		due: DateTime,
	) -> Result<(), ValueError> {
		state.forget_pass_armed = Some(due.to_order());
		Self::write(store, &state)
	}

	pub fn set_forget_pass_armed(store: &mut dyn StateStore, due: Option<DateTime>) -> Result<(), ValueError> {
		let mut state = Self::read(store)?.unwrap_or_default();
		let armed = due.map(|due| due.to_order());
		if state.forget_pass_armed == armed {
			return Ok(());
		}
		state.forget_pass_armed = armed;
		Self::write(store, &state)
	}

	fn read(store: &mut dyn StateStore) -> Result<Option<SealLedgerState>, ValueError> {
		let Some(bytes) = store.state_get(from_ref(&seal_ledger_key()))?.pop().flatten() else {
			return Ok(None);
		};
		Ok(Some(decode(&bytes)?))
	}

	fn write(store: &mut dyn StateStore, state: &SealLedgerState) -> Result<(), ValueError> {
		store.state_set(vec![(seal_ledger_key(), state.encode_state()?)])
	}
}

#[cfg(test)]
mod tests;
