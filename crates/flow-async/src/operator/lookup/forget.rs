// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::state::seal::{ledger::FiredAt, rule::SealRule};
use reifydb_model::{
	key::{
		operator::{
			keyspace::join::JoinLeft,
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Asc,
	},
	state::{timer::TimerKind, typed::typed_key},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, row_number::RowNumber},
};

use super::store::read_key;
use crate::operator::host::HostContext;

const LEFT_SIDE: u8 = 0;

pub(crate) const FORGET_BATCH: usize = 256;

#[derive(Debug, Default)]
pub(crate) struct LookupForget {
	forget: Option<Duration>,
}

impl LookupForget {
	pub(crate) fn new(forget: Option<Duration>) -> Self {
		Self {
			forget,
		}
	}

	pub(crate) fn timer_key() -> EncodedKey {
		EncodedKey::new(Vec::new())
	}

	pub(crate) fn move_rows(
		&mut self,
		host: &mut dyn HostContext,
		cleared: &[(GroupId, RowNumber)],
		armed: &[(GroupId, RowNumber, DateTime)],
	) -> Result<(), ValueError> {
		let Some(forget) = self.forget else {
			return Ok(());
		};
		if cleared.is_empty() && armed.is_empty() {
			return Ok(());
		}
		let rule = SealRule::of(forget);
		host.join_forget_clear(LEFT_SIDE, cleared)?;
		let last: BTreeMap<RowNumber, (GroupId, DateTime)> =
			armed.iter().map(|&(group, row, at)| (row, (group, at))).collect();
		let sealed: Vec<(GroupId, RowNumber, DateTime)> =
			last.into_iter().map(|(row, (group, at))| (group, row, rule.seal_instant(at).at())).collect();
		host.join_forget_arm(LEFT_SIDE, &sealed)?;
		self.resync_timer(host)
	}

	pub(crate) fn free_due(&mut self, host: &mut dyn HostContext, fired: FiredAt) -> Result<(), ValueError> {
		if self.forget.is_none() {
			return Ok(());
		}
		let due = host.join_due_pop(fired.at(), FORGET_BATCH)?;
		if !due.is_empty() {
			let left = due
				.iter()
				.filter(|entry| !entry.group.is_root())
				.map(|entry| typed_key::<JoinLeft>(entry.group, &Asc(entry.row_number)));
			let reads = due.iter().map(|entry| read_key(entry.row_number));
			let doomed: Vec<GroupStateKey> = left.chain(reads).collect();
			host.state_remove(&doomed)?;
			host.join_forget_free(&due)?;
		}
		self.resync_timer(host)
	}

	fn resync_timer(&mut self, host: &mut dyn HostContext) -> Result<(), ValueError> {
		match host.join_forget_min()? {
			Some(at) => host.arm_timer(at, TimerKind::ForgetPass, &Self::timer_key()),
			None => host.disarm_timer_by_key(TimerKind::ForgetPass, &Self::timer_key()),
		}
	}
}
