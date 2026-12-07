// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::sync::Arc;

#[cfg(reifydb_assertions)]
use arrow_array::{ArrayRef, Float64Array, RecordBatch};
#[cfg(reifydb_assertions)]
use reifydb_core::value::column::headers::ColumnHeaders;
use reifydb_core::{
	util::budget::MemoryBudget,
	value::{
		batch::{batch, size::data_size},
		column::factory::int32,
	},
};
#[cfg(reifydb_assertions)]
use reifydb_evaluate::stack::SymbolTable;
#[cfg(reifydb_assertions)]
use reifydb_test_harness::engine::create_test_admin_transaction;
#[cfg(reifydb_assertions)]
use reifydb_transaction::transaction::Transaction;
use reifydb_value::byte_size::ByteSize;
#[cfg(reifydb_assertions)]
use reifydb_value::{error::ValueError, params::Params, value::identity::IdentityId};

use super::charge_query_memory_bytes;
#[cfg(reifydb_assertions)]
use super::{QueryContext, QueryNode, query_budget};
#[cfg(reifydb_assertions)]
use crate::vm::services::Services;

#[test]
fn charge_query_memory_delta_charges_and_rejects_over_budget() {
	let budget = MemoryBudget::new(ByteSize::from_kib(1));
	let mut charged = 0usize;

	let small = batch(vec![int32("c", [1i32, 2, 3, 4])]).expect("one int32 column");
	let small_size = data_size(&small).expect("an int32 batch has a data size");
	charge_query_memory_bytes(&budget, &mut charged, small_size).expect("small buffer fits under 1 KiB");
	let after_first = budget.used().as_bytes();
	assert!(after_first > 0, "charging a non-empty buffer must consume budget");
	assert_eq!(charged as u64, after_first, "charged must track exactly what the budget recorded");

	charge_query_memory_bytes(&budget, &mut charged, small_size).expect("re-charge of the same buffer is free");
	assert_eq!(budget.used().as_bytes(), after_first, "delta charging must not double count an unchanged buffer");

	let big = batch(vec![int32("c", 0..4000i32)]).expect("one int32 column");
	let mut big_charged = 0usize;
	let big_size = data_size(&big).expect("an int32 batch has a data size");
	let err = charge_query_memory_bytes(&budget, &mut big_charged, big_size).unwrap_err();
	assert_eq!(err.0.code, "QUERY_006", "an over-budget charge must raise the memory-limit diagnostic");
}

#[cfg(reifydb_assertions)]
struct NegativeZeroNode;

#[cfg(reifydb_assertions)]
impl QueryNode for NegativeZeroNode {
	fn initialize<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &QueryContext) -> Result<(), ValueError> {
		Ok(())
	}

	fn next<'a>(
		&mut self,
		_rx: &mut Transaction<'a>,
		_ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		let column: ArrayRef = Arc::new(Float64Array::from(vec![-0.0f64]));
		Ok(Some(RecordBatch::try_from_iter([("c", column)]).unwrap()))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		None
	}
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not canonical")]
fn test_box_next_with_negative_zero_panics() {
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut ctx = QueryContext {
		services: services.clone(),
		source: None,
		batch_size: 1,
		params: Params::default(),
		symbols: SymbolTable::new(),
		identity: IdentityId::system(),
		memory: query_budget(&services),
		statement: txn.context().statement,
	};
	let mut node: Box<dyn QueryNode> = Box::new(NegativeZeroNode);
	let _ = <Box<dyn QueryNode> as QueryNode>::next(&mut node, &mut Transaction::Admin(&mut txn), &mut ctx);
}
