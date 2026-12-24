// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::operator::filter::FilterOperator;
use reifydb_model::interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability};
use reifydb_value::error::ValueError;

use crate::operator::{
	HostOperator, OperatorOutput,
	host::{HostContext, HostFind},
};

impl HostOperator for FilterOperator {
	fn id(&self) -> OperatorId {
		self.id()
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(self.apply(&mut HostFind(host), change)?.into())
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}
