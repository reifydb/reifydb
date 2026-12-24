// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::operator::sort::SortOperator;
use reifydb_model::interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability};
use reifydb_value::error::ValueError;

use crate::operator::{HostOperator, OperatorOutput, host::HostContext};

impl HostOperator for SortOperator {
	fn id(&self) -> OperatorId {
		self.id()
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(SortOperator::apply(self, change).into())
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}
