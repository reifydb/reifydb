// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	state::timer::{TimerKind, TimerMove},
};
use reifydb_value::error::ValueError;

use crate::{timer::wheel::TimerWheel, transaction::FlowTransaction};

pub trait TimerExtension: FlowTransaction {
	fn arm_timer(&mut self, operator: OperatorId, timer: &Timer) -> Result<(), ValueError> {
		TimerWheel::arm(operator, self, timer)
	}

	fn disarm_timer(&mut self, operator: OperatorId, timer: &Timer) -> Result<(), ValueError> {
		TimerWheel::disarm(operator, self, timer)
	}

	fn rearm_timers(
		&mut self,
		operator: OperatorId,
		kind: TimerKind,
		moves: &[TimerMove],
	) -> Result<(), ValueError> {
		TimerWheel::rearm(operator, self, kind, moves)
	}

	fn disarm_timer_by_key(
		&mut self,
		operator: OperatorId,
		kind: TimerKind,
		key: &EncodedKey,
	) -> Result<(), ValueError> {
		TimerWheel::disarm_by_key(operator, self, kind, key)
	}
}

impl<T: FlowTransaction> TimerExtension for T {}
