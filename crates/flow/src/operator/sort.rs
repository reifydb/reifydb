// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::interface::{catalog::flow::OperatorId, change::Change};
use reifydb_value::error::ValueError;

pub struct SortOperator {
	operator: OperatorId,
	parent_layout: Option<RowLayout>,
}

impl SortOperator {
	pub fn new(parent_layout: Option<RowLayout>, operator: OperatorId) -> Self {
		Self {
			operator,
			parent_layout,
		}
	}

	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.parent_layout.clone())
	}

	pub fn apply(&self, change: Change) -> Change {
		Change::from_flow(self.operator, change.version, change.diffs, change.changed_at)
	}
}
