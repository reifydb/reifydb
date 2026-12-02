// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		any::TaggedKey,
		operator::state::{GroupStateKey, group::GroupId, group_key::GroupStateRange},
	},
};
use reifydb_value::{count::Count, error::ValueError, reifydb_assertions};

use crate::{
	operator::state::forget_pass_outcome::ForgetPassOutcome,
	transaction::state::{StateExtension, StateRange},
};

pub trait ForgetPassExtension: StateExtension {
	fn forget_group_identities(
		&mut self,
		operator: OperatorId,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		let mut left = limit;
		let mut outcomes = Vec::with_capacity(groups.len());
		for group in groups {
			if left == 0 {
				outcomes.push(ForgetPassOutcome {
					removed: Count::ZERO,
					more: true,
				});
				continue;
			}
			let outcome = self.forget_group_identity(operator, *group, left)?;
			left = left.saturating_sub(outcome.removed.as_u64() as usize);
			outcomes.push(outcome);
		}
		Ok(outcomes)
	}

	fn forget_group_identity(
		&mut self,
		operator: OperatorId,
		group: GroupId,
		limit: usize,
	) -> Result<ForgetPassOutcome, ValueError> {
		reifydb_assertions! {
			assert!(
				!group.is_root(),
				"group id 0 is the root group; forgetting its identity would delete the timer wheel, the due index and the forget pass queue"
			);
		}
		if group.is_root() {
			return Ok(ForgetPassOutcome::NOTHING);
		}
		let outcome = self.forget_identity_keyspaces(operator, group, limit)?;
		self.operator_store().invalidate_group(operator, group)?;
		Ok(outcome)
	}

	fn forget_identity_keyspaces(
		&mut self,
		operator: OperatorId,
		group: GroupId,
		limit: usize,
	) -> Result<ForgetPassOutcome, ValueError> {
		if limit == 0 {
			return Ok(ForgetPassOutcome::NOTHING);
		}
		let query = StateRange::forward(GroupStateRange::GroupIdentity(group), "forget_pass::keyspace")
			.limit(limit);
		let batch = self.state_range(operator, query)?;
		let keys: Vec<GroupStateKey> = batch
			.items
			.iter()
			.map(|item| {
				let TaggedKey::OperatorState(decoded) = &item.key else {
					panic!("state_range must return OperatorState keys");
				};
				GroupStateKey::from_framed(decoded.inner())
					.expect("operator state rows carry a framed inner key")
			})
			.collect();
		self.state_remove(operator, &keys)?;
		Ok(ForgetPassOutcome {
			removed: Count::new(keys.len() as u64),
			more: batch.has_more,
		})
	}
}

impl<T: StateExtension> ForgetPassExtension for T {}
