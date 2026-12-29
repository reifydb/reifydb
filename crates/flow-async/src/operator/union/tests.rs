// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow::operator::union::lane::UnionLanes;

use super::*;

#[test]
fn union_reports_no_operator_sample() {
	assert!(HostOperator::sample(&UnionOperator::new(
		OperatorId(1),
		None,
		vec![OperatorId(2), OperatorId(3)],
		UnionLanes::new(OperatorId(1), 1, [Some(0), Some(1)]),
	))
	.is_none());
}
