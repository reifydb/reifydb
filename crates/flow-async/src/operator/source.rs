// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability};
use reifydb_flow::operator::source::SourceOperator;
use reifydb_value::error::ValueError;

use crate::operator::{HostOperator, host::HostContext};

impl HostOperator for SourceOperator {
	fn id(&self) -> OperatorId {
		self.id()
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		SourceOperator::apply(self, change)
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}
