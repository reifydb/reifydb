// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow::operator::sink::table::TableSink;
use reifydb_flow_window::timer::Timer;
use reifydb_model::interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability};
use reifydb_value::error::ValueError;

use super::{
	DurableSink, decoded_input,
	row_ttl::{RowTtl, source::KeySource},
};
use crate::{operator::OperatorOutput, transaction::deferred::DeferredTransaction};

impl DurableSink for TableSink {
	fn id(&self) -> OperatorId {
		TableSink::id(self)
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let changed_at = change.changed_at;
		let (layout, change) =
			decoded_input(txn, TableSink::id(self), self.input_layout(), change, self.view().columns())?;
		TableSink::apply(self, txn, &layout, change)?;
		Ok(Change::from_flow(TableSink::id(self), version, Vec::new(), changed_at))
	}
}

pub struct SinkTableViewOperator {
	sink: TableSink,
	row_ttl: RowTtl,
}

impl SinkTableViewOperator {
	pub fn new(sink: TableSink, row_ttl: RowTtl) -> Self {
		Self {
			sink: sink.tracking_rows(),
			row_ttl,
		}
	}
}

impl DurableSink for SinkTableViewOperator {
	fn id(&self) -> OperatorId {
		self.sink.id()
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let changed_at = change.changed_at;
		let (layout, change) = decoded_input(
			txn,
			self.sink.id(),
			self.sink.input_layout(),
			change,
			self.sink.view().columns(),
		)?;
		let writes = self.sink.apply(txn, &layout, change)?;
		for partition in self.row_ttl.track(txn, writes)? {
			self.sink.forget_partition(txn, partition)?;
		}
		Ok(Change::from_flow(self.sink.id(), version, Vec::new(), changed_at))
	}

	fn on_timer(
		&mut self,
		txn: &mut DeferredTransaction,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		let outcome = self.row_ttl.on_timer(txn, &timer)?;
		for partition in outcome.emptied {
			self.sink.forget_partition(txn, partition)?;
		}
		Ok(outcome.output)
	}

	fn row_keys(&self) -> Option<KeySource> {
		Some(self.row_ttl.keys())
	}
}

#[cfg(test)]
mod tests;
