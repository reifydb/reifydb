// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err,
};
use reifydb_flow::operator::source::decode_change;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::error::ValueError;

use crate::operator::{
	HostOperator,
	host::HostContext,
	take::{TakeInput, TakeOperator, TakeRows},
};

fn input_of(layout: &RowLayout, rows: Arc<[Row]>) -> Result<TakeInput, ValueError> {
	TakeInput::new(rows_layout(layout, &rows)?, rows)
}

impl HostOperator for TakeOperator {
	fn id(&self) -> OperatorId {
		self.plan.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let (layout, change) = match &self.plan.input_layout {
			Some(input) => decode_change(host, input, change)?,
			None if change.diffs.is_empty() => (RowLayout::empty(), change),
			None => return internal_err!("take {} has no input layout", self.plan.operator.0),
		};
		let output_layout = self.output_layout()?;
		let mut state = self.plan.load_take_state(host)?;
		let mut rows = TakeRows::of(&state);

		let mut outputs = Vec::new();
		let version = change.version;

		for diff in change.diffs {
			let output = match diff {
				Diff::Insert {
					post,
					..
				} => self.plan.apply_insert_diff(
					&mut state,
					&mut rows,
					input_of(&layout, post)?,
					&mut self.shape,
				)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.plan.apply_update_diff(
					&mut state,
					&mut rows,
					input_of(&layout, pre)?,
					input_of(&layout, post)?,
					&mut self.shape,
				)?,
				Diff::Remove {
					pre,
					..
				} => self.plan.apply_remove_diff(
					&mut state,
					&mut rows,
					input_of(&layout, pre)?,
					&mut self.shape,
				)?,
			};
			outputs.extend(output);
		}

		self.plan.assert_candidates_stay_older_than_live(&state);
		let loaded = self.plan.load_rows(host, &outputs)?;
		let mut output_diffs = Vec::new();
		for output in outputs {
			output.finish(&loaded, output_layout.as_ref().unwrap_or(&layout), &mut output_diffs)?;
		}
		self.plan.store_take_state(host, &state)?;
		self.plan.store_rows(host, &state, rows)?;

		if output_layout.is_none() && !output_diffs.is_empty() {
			return internal_err!("rows from take {} have no output layout", self.plan.operator.0);
		}
		Ok(Change::from_flow(self.plan.operator, version, output_diffs, change.changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}
