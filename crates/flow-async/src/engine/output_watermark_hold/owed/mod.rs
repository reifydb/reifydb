// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_window::state::seal::rule::SEAL_GATE_STEP;
use reifydb_model::interface::catalog::flow::OperatorId;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{timer::wheel::TimerWheel, transaction::FlowTransaction};

pub(crate) struct OwedTimers {
	pub(crate) flow_watermark: Option<DateTime>,
}

fn below(input: DateTime, due: DateTime) -> DateTime {
	input.min(due.checked_sub(SEAL_GATE_STEP).unwrap_or(due))
}

impl OwedTimers {
	fn owed<T: FlowTransaction>(
		&self,
		txn: &mut T,
		operator: OperatorId,
	) -> Result<Option<(DateTime, DateTime)>, ValueError> {
		let Some(flow_watermark) = self.flow_watermark else {
			return Ok(None);
		};
		Ok(TimerWheel::earliest(operator, txn)?
			.filter(|due| *due <= flow_watermark)
			.map(|due| (flow_watermark, due)))
	}

	pub(crate) fn cap<T: FlowTransaction>(
		&self,
		txn: &mut T,
		operator: OperatorId,
		input: DateTime,
	) -> Result<DateTime, ValueError> {
		Ok(match self.owed(txn, operator)? {
			Some((_, due)) => below(input, due),
			None => input,
		})
	}

	pub(crate) fn member_caps<T: FlowTransaction>(
		&self,
		txn: &mut T,
		operator: OperatorId,
		input: DateTime,
		members: usize,
	) -> Result<Vec<DateTime>, ValueError> {
		let Some((flow_watermark, _)) = self.owed(txn, operator)? else {
			return Ok(vec![input; members]);
		};
		let earliest = TimerWheel::earliest_due_by_member(operator, txn, flow_watermark, members)?;
		Ok(earliest.into_iter().map(|due| due.map_or(input, |due| below(input, due))).collect())
	}
}

#[cfg(test)]
mod tests;
