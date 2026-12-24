// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::operator::append::AppendOperator;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	metrics::heap::OperatorSample,
};
use reifydb_value::error::ValueError;

use crate::operator::{HostOperator, OperatorOutput, host::HostContext};

const CAPABILITIES: &[OperatorCapability] = OperatorCapability::STANDARD;

impl HostOperator for AppendOperator {
	fn id(&self) -> OperatorId {
		self.id()
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		None
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(self.apply(change)?.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		Ok(None)
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}

#[cfg(test)]
mod tests;
