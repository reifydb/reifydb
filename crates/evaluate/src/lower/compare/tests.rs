// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use super::{BetweenUdf, CompareCast};
use crate::lower::volatile;

fn cast_at(column: u32) -> CompareCast {
	CompareCast {
		target: ValueType::Int64,
		fragment: Fragment::statement("a", 1, column),
		signature: volatile(),
	}
}

fn between_at(column: u32) -> BetweenUdf {
	BetweenUdf {
		fragment: Fragment::statement("between", 1, column),
		signature: volatile(),
	}
}

#[test]
fn two_compare_casts_at_different_spans_are_not_equal() {
	assert_ne!(cast_at(1), cast_at(9));
	assert_eq!(cast_at(1), cast_at(1));
}

#[test]
fn two_betweens_at_different_spans_are_not_equal() {
	assert_ne!(between_at(1), between_at(9));
	assert_eq!(between_at(1), between_at(1));
}
