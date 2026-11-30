// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::column::arith::{ArithOp, context::ArithContext};
use reifydb_value::fragment::Fragment;

use super::ArithUdf;
use crate::lower::volatile;

fn add_at(column: u32) -> ArithUdf {
	ArithUdf {
		op: ArithOp::Add,
		arith: ArithContext::default(),
		fragment: Fragment::statement("a+b", 1, column),
		signature: volatile(),
	}
}

#[test]
fn two_arith_calls_at_different_spans_are_not_equal() {
	assert_ne!(add_at(1), add_at(9));
	assert_eq!(add_at(1), add_at(1));
}
