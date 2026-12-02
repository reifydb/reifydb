// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::compound::PrefixOperator;
use reifydb_value::fragment::Fragment;

use super::PrefixUdf;
use crate::lower::volatile;

fn negate_at(column: u32) -> PrefixUdf {
	PrefixUdf {
		operator: PrefixOperator::Minus(Fragment::statement("-", 1, column)),
		fragment: Fragment::statement("-", 1, column),
		signature: volatile(),
	}
}

#[test]
fn two_negations_at_different_spans_are_not_equal() {
	assert_ne!(negate_at(1), negate_at(9));
	assert_eq!(negate_at(1), negate_at(1));
}
