// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod option;

use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

pub(crate) fn output_len(left: usize, right: usize) -> usize {
	if left == 1 {
		right
	} else {
		left
	}
}

pub fn length_mismatch(left: usize, right: usize, fragment: &Fragment) -> ValueError {
	TypeError::Runtime {
		kind: RuntimeErrorKind::ColumnLengthMismatch {
			left,
			right,
			fragment: fragment.clone(),
		},
		message: format!("cannot combine a column of {left} rows with a column of {right} rows"),
	}
	.into()
}
