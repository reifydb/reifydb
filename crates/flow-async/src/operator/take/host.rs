// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::interface::{
	catalog::flow::OperatorId,
	change::{Change, Diff},
	flow::OperatorCapability,
};
use reifydb_flow::operator::source::decode_change;
use reifydb_value::error::ValueError;

use crate::operator::{
	HostOperator,
	host::HostContext,
	take::{TakeOperator, TakeRows},
};

impl HostOperator for TakeOperator {
	fn id(&self) -> OperatorId {
		self.plan.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let change = decode_change(host, change)?;
		let mut state = self.plan.load_take_state(host)?;
		let mut rows = TakeRows::of(&state);

		let mut outputs = Vec::new();
		let version = change.version;

		for diff in change.diffs {
			let output = match diff {
				Diff::Insert {
					post,
					..
				} => self.plan.apply_insert_diff(&mut state, &mut rows, post, &mut self.shape)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.plan.apply_update_diff(&mut state, &mut rows, pre, post, &mut self.shape)?,
				Diff::Remove {
					pre,
					..
				} => self.plan.apply_remove_diff(&mut state, &mut rows, pre, &mut self.shape)?,
			};
			outputs.extend(output);
		}

		self.plan.assert_candidates_stay_older_than_live(&state);
		let loaded = self.plan.load_rows(host, &outputs)?;
		let mut output_diffs = Vec::new();
		for output in outputs {
			output.finish(&loaded, &mut output_diffs)?;
		}
		self.plan.store_take_state(host, &state)?;
		self.plan.store_rows(host, &state, rows)?;

		Ok(Change::from_flow(self.plan.operator, version, output_diffs, change.changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}
