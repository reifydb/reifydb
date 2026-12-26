// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::timer::Timer;
use reifydb_model::state::timer::TimerKind;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	operator::sink::row_ttl::RowTtl,
	timer::{extension::TimerExtension, wheel::TimerWheel},
	transaction::deferred::DeferredTransaction,
};

const BUCKET_NANOS: i64 = 1_000_000_000;

impl RowTtl {
	pub(crate) fn timer_key(&self) -> EncodedKey {
		EncodedKey::new(Vec::new())
	}

	pub(crate) fn armed_due(&self, txn: &mut DeferredTransaction) -> Result<Option<DateTime>, ValueError> {
		TimerWheel::armed(self.operator, txn, TimerKind::RowTtl, &self.timer_key())
	}

	pub(crate) fn arm(&self, txn: &mut DeferredTransaction, earliest: Option<DateTime>) -> Result<(), ValueError> {
		if self.armed_due(txn)? == earliest {
			return Ok(());
		}
		let key = self.timer_key();
		match earliest {
			Some(due) => txn.arm_timer(
				self.operator,
				&Timer {
					due,
					kind: TimerKind::RowTtl,
					key,
				},
			),
			None => txn.disarm_timer_by_key(self.operator, TimerKind::RowTtl, &key),
		}
	}
}

pub(crate) fn bucket(due: DateTime) -> DateTime {
	let nanos = due.to_nanos();
	DateTime::from_nanos(nanos.saturating_sub(nanos.rem_euclid(BUCKET_NANOS)))
}
