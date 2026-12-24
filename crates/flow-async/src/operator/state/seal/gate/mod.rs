// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::state::timer::{TimerKind, TimerMove, TimerStore};
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::operator::state::seal::rule::{EvictionRule, SealRule};

pub fn rearm_seal(
	store: &mut dyn TimerStore,
	rule: SealRule,
	key: &EncodedKey,
	before: Option<u64>,
	after: Option<u64>,
) -> Result<(), ValueError> {
	if before == after {
		return Ok(());
	}
	if let Some(before) = before {
		store.disarm_timer(rule.seal_instant_from_order(before).at(), TimerKind::Seal, key)?;
	}
	if let Some(after) = after {
		store.arm_timer(rule.seal_instant_from_order(after).at(), TimerKind::Seal, key)?;
	}
	Ok(())
}

pub fn seal_move(rule: SealRule, key: EncodedKey, before: Option<u64>, after: Option<u64>) -> TimerMove {
	TimerMove {
		key,
		before: before.map(|order| rule.seal_instant_from_order(order).at()),
		after: after.map(|order| rule.seal_instant_from_order(order).at()),
	}
}

pub struct EvictionGate {
	rule: EvictionRule,
}

impl EvictionGate {
	pub fn new(span: Duration) -> Self {
		Self {
			rule: EvictionRule::rolling(span),
		}
	}

	pub fn rearm(
		&self,
		store: &mut dyn TimerStore,
		key: &EncodedKey,
		before: Option<u64>,
		after: Option<u64>,
	) -> Result<(), ValueError> {
		if before == after {
			return Ok(());
		}
		if let Some(before) = before {
			store.disarm_timer(self.rule.eviction_instant_from_order(before).at(), TimerKind::Seal, key)?;
		}
		if let Some(after) = after {
			store.arm_timer(self.rule.eviction_instant_from_order(after).at(), TimerKind::Seal, key)?;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
