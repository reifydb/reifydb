// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow::operator::append::lane::AppendLanes;

use super::*;

#[test]
fn append_reports_no_operator_sample() {
	assert!(HostOperator::sample(&AppendOperator::new(
		OperatorId(1),
		None,
		vec![OperatorId(2), OperatorId(3)],
		AppendLanes::new(OperatorId(1), 1, [Some(0), Some(1)]),
	))
	.is_none());
}
