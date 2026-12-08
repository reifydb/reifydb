// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::query::{QueryContext, QueryNode};

pub fn next_batch<N: QueryNode + ?Sized>(
	node: &mut N,
	rx: &mut Transaction<'_>,
	ctx: &mut QueryContext,
) -> Result<Option<RecordBatch>, ValueError> {
	let mut rows = Vec::new();
	while (rows.len() as u64) < ctx.batch_size.max(1) {
		match node.next(rx, ctx)? {
			Some(row) => rows.push(row),
			None => break,
		}
	}
	match rows.is_empty() {
		true => Ok(None),
		false => Ok(Some(collect_batch(node.layout(), &rows)?)),
	}
}
