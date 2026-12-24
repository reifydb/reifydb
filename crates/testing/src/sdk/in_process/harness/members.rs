// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_async::operator::{
	HostOperator, OperatorOutput, TargetedDiffs, apply::ApplyOperator, host::TxnHostContext,
};
use reifydb_model::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diffs},
	},
	internal_err,
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{MountedOperator, OperatorMetadata},
};
use reifydb_value::error::ValueError;

use crate::sdk::{
	in_process::{
		counting::{CountingHost, drop_host_only_calls},
		harness::InProcessOperatorHarness,
		transaction::TestFlowTransaction,
	},
	laid::assert_change_declared_optional,
};

pub(crate) fn host_of<'a>(
	txn: &'a mut TestFlowTransaction,
	operator: &ApplyOperator,
	id: OperatorId,
) -> TxnHostContext<'a, TestFlowTransaction> {
	TxnHostContext::with_forget(txn, id, operator.forget()).with_member_states(operator.member_states())
}

pub(crate) fn silent_member_output(operator: &ApplyOperator, output: &OperatorOutput) -> bool {
	!operator.member_states().is_empty() && output.is_empty()
}

fn member_diffs(output: TargetedDiffs, operator: OperatorId, members: usize) -> Result<Vec<Diffs>, ValueError> {
	let mut diffs = match output {
		TargetedDiffs::PerMember(diffs) => diffs,
		TargetedDiffs::All(diffs) if diffs.is_empty() => Vec::new(),
		TargetedDiffs::All(_) => {
			return internal_err!(
				"operator {} emitted to all children but declares {members} members",
				operator.0
			);
		}
	};
	if diffs.len() > members {
		return internal_err!(
			"operator {} emitted to member {} but declares {members} members",
			operator.0,
			diffs.len() - 1
		);
	}
	diffs.resize_with(members, Diffs::default);
	Ok(diffs)
}

impl<C: MountedOperator + OperatorMetadata + 'static> InProcessOperatorHarness<C> {
	pub(crate) fn run(&mut self, input: Change) -> Result<OperatorOutput, SdkError> {
		if let Some(layout) = self.input_layout.as_ref() {
			assert_change_declared_optional(layout, &input);
		}
		let host = host_of(&mut self.txn, &self.operator, self.operator_id);
		Ok(match self.calls.as_mut() {
			Some(calls) => {
				let output = self.operator.apply(&mut CountingHost::new(host, calls), input);
				drop_host_only_calls(calls);
				output?
			}
			None => self.operator.apply(&mut { host }, input)?,
		})
	}

	pub fn apply_members(&mut self, input: Change) -> Result<Vec<Change>, SdkError> {
		let version = input.version;
		let output = self.run(input)?;
		let members = self.operator.member_states().len();
		let layout = HostOperator::output_layout(&self.operator)?;
		Ok(member_diffs(output.diffs, self.operator_id, members)?
			.into_iter()
			.map(|diffs| {
				let change = Change::from_flow(self.operator_id, version, diffs, output.changed_at);
				if let Some(layout) = &layout {
					assert_change_declared_optional(layout, &change);
				}
				change
			})
			.collect())
	}
}
