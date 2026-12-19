// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{key::operator::state::group::GroupId, state::timer::TimerKind};
use reifydb_value::{
	error::ValueError,
	util::hash::xxh3_128,
	value::{datetime::DateTime, duration::Duration, row_number::RowNumber},
};

use super::store::{ReadLedger, StoredRead};
use crate::operator::{
	host::HostContext,
	join::{state::JoinSide, store::Store},
	state::seal::{ledger::FiredAt, rule::SealRule},
};

const LEFT_SIDE: u8 = 0;

const FORGET_BATCH: usize = 256;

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
		cleared: &[RowNumber],
		armed: &[(RowNumber, DateTime)],
	) -> Result<(), ValueError> {
		let Some(forget) = self.forget else {
			return Ok(());
		};
		if cleared.is_empty() && armed.is_empty() {
			return Ok(());
		}
		let rule = SealRule::of(forget);
		let cleared: Vec<(GroupId, RowNumber)> = cleared.iter().map(|row| (GroupId::ROOT, *row)).collect();
		host.join_forget_clear(LEFT_SIDE, &cleared)?;
		let sealed: Vec<(GroupId, RowNumber, DateTime)> =
			armed.iter().map(|(row, at)| (GroupId::ROOT, *row, rule.seal_instant(*at).at())).collect();
		host.join_forget_arm(LEFT_SIDE, &sealed)?;
		self.resync_timer(host)
	}

	pub(crate) fn free_due(&mut self, host: &mut dyn HostContext, fired: FiredAt) -> Result<(), ValueError> {
		if self.forget.is_none() {
			return Ok(());
		}
		loop {
			let due = host.join_due_pop(fired.at(), FORGET_BATCH)?;
			if due.is_empty() {
				break;
			}
			let mut ledger = ReadLedger::read(host, due.iter().map(|entry| entry.row_number))?;
			let left = Store::new(JoinSide::Left, Vec::new());
			for entry in &due {
				if let Some(StoredRead {
					key: Some(key),
					..
				}) = ledger.take(entry.row_number)?
				{
					left.remove_row_in(
						host,
						left.group_of(&xxh3_128(key.as_bytes())),
						&[entry.row_number],
					)?;
				}
			}
			ledger.commit(host)?;
			host.join_forget_free(&due)?;
			if due.len() < FORGET_BATCH {
				break;
			}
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
