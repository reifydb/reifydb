// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	error::diagnostic::query::column_not_found,
	interface::{catalog::flow::OperatorId, change::Change},
	sort::SortKey,
};
use reifydb_value::{error, error::ValueError};

pub struct SortOperator {
	operator: OperatorId,
	parent_layout: Option<RowLayout>,
	by: Vec<SortKey>,
}

impl SortOperator {
	pub fn new(parent_layout: Option<RowLayout>, operator: OperatorId) -> Self {
		Self {
			operator,
			parent_layout,
			by: Vec::new(),
		}
	}

	pub fn with_keys(mut self, by: Vec<SortKey>) -> Self {
		self.by = by;
		self
	}

	pub fn check_names(&self) -> Result<(), ValueError> {
		let Some(layout) = self.parent_layout.as_ref() else {
			return Ok(());
		};
		match self.by.iter().find(|key| layout.resolve(key.column.text()).is_none()) {
			Some(key) => Err(error!(column_not_found(key.column.clone()))),
			None => Ok(()),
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
