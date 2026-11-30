// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, RecordBatch};
use reifydb_evaluate::stack::Variable;

use super::Stack;

fn negative_zero_batch() -> RecordBatch {
	let column: ArrayRef = Arc::new(Float64Array::from(vec![-0.0f64]));
	RecordBatch::try_from_iter([("c", column)]).unwrap()
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not canonical")]
fn test_push_columns_with_negative_zero_panics() {
	Stack::new().push(Variable::Columns {
		batch: negative_zero_batch(),
	});
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not canonical")]
fn test_push_for_iterator_with_negative_zero_panics() {
	Stack::new().push(Variable::ForIterator {
		batch: negative_zero_batch(),
		index: 0,
	});
}
