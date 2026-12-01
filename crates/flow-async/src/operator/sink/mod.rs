// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(test)]
mod partition;
pub mod queue_view;
pub mod ringbuffer_view;
pub mod row_ttl;
pub mod series_view;
pub mod view;

use reifydb_core::interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability};
use reifydb_value::error::ValueError;

use crate::{operator::TimedOutput, timer::Timer, transaction::deferred::DeferredTransaction};

pub trait DurableSink: Send {
	fn id(&self) -> OperatorId;

	fn capabilities(&self) -> &[OperatorCapability];

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError>;

	fn on_timer(
		&mut self,
		_txn: &mut DeferredTransaction,
		_timer: Timer,
	) -> Result<Option<TimedOutput>, ValueError> {
		Ok(None)
	}
}

pub type BoxedDurableSink = Box<dyn DurableSink>;

#[cfg(test)]
mod tests;
