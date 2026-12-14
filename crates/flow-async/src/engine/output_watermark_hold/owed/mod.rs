// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::flow::{FlowId, OperatorId};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	operator::state::seal::rule::SEAL_GATE_STEP,
	timer::{registry::TimerRegistry, wheel::TimerWheel},
	transaction::FlowTransaction,
};

pub(crate) struct OwedTimers<'a> {
	pub(crate) timers: &'a TimerRegistry,
	pub(crate) flow_watermark: Option<DateTime>,
}

fn below(input: DateTime, due: DateTime) -> DateTime {
	input.min(due.checked_sub(SEAL_GATE_STEP).unwrap_or(due))
}

impl OwedTimers<'_> {
	fn owed(&self, flow: FlowId, operator: OperatorId) -> Option<(DateTime, DateTime)> {
		match (self.flow_watermark, self.timers.earliest(flow, operator)) {
			(Some(flow_watermark), Some(due)) if due <= flow_watermark => Some((flow_watermark, due)),
			_ => None,
		}
	}

	pub(crate) fn cap(&self, flow: FlowId, operator: OperatorId, input: DateTime) -> DateTime {
		match self.owed(flow, operator) {
			Some((_, due)) => below(input, due),
			None => input,
		}
	}

	pub(crate) fn member_caps<T: FlowTransaction>(
		&self,
		txn: &mut T,
		flow: FlowId,
		operator: OperatorId,
		input: DateTime,
		members: usize,
	) -> Result<Vec<DateTime>, ValueError> {
		let Some((flow_watermark, _)) = self.owed(flow, operator) else {
			return Ok(vec![input; members]);
		};
		let earliest = TimerWheel::earliest_due_by_member(operator, txn, flow_watermark, members)?;
		Ok(earliest.into_iter().map(|due| due.map_or(input, |due| below(input, due))).collect())
	}
}

#[cfg(test)]
mod tests;
