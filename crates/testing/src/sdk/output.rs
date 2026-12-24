// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_async::operator::{OperatorOutput, TargetedDiffs};
use reifydb_model::{
	common::ChangeVersion,
	interface::{catalog::flow::OperatorId, change::Change},
	internal_err,
};
use reifydb_value::error::ValueError;

pub fn single_change(
	output: OperatorOutput,
	operator: OperatorId,
	version: ChangeVersion,
) -> Result<Change, ValueError> {
	match output.diffs {
		TargetedDiffs::All(diffs) => Ok(Change::from_flow(operator, version, diffs, output.changed_at)),
		TargetedDiffs::PerMember(members) => internal_err!(
			"operator {} emitted to {} members but the harness reads one output",
			operator.0,
			members.len()
		),
	}
}
