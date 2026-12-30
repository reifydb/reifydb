// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod pending;
#[cfg(feature = "column")]
pub(crate) mod pool;

use reifydb_codec::row::layout::{LayoutColumn, RowLayout};
#[cfg(reifydb_assertions)]
use reifydb_codec::row::shape::{id::RowShapeId, registered::RegisteredRowShape};
#[cfg(reifydb_assertions)]
use reifydb_codec::row::{
	bytes::RowBuilder,
	shape::{RowFamily, RowShape},
	view::{Row, RowBase, RowSlot},
};
use reifydb_model::{util::budget::MemoryBudget, value::rows::typed_rows};
#[cfg(reifydb_assertions)]
use reifydb_rql_evaluate::stack::SymbolTable;
#[cfg(reifydb_assertions)]
use reifydb_testing::engine::create_test_admin_transaction;
#[cfg(reifydb_assertions)]
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	byte_size::ByteSize,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};
#[cfg(reifydb_assertions)]
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{identity::IdentityId, row_number::RowNumber},
};
#[cfg(reifydb_assertions)]
use smallvec::{SmallVec, smallvec};

use super::charge_query_memory_bytes;
#[cfg(reifydb_assertions)]
use super::{Next, QueryContext, QueryNode, query_budget};
#[cfg(reifydb_assertions)]
use crate::vm::services::Services;

fn rows_charge(count: usize) -> usize {
	// Inline int32 overlay values hold no heap, so a 16 byte text value gives each row a real charge.
	let (_, rows) = typed_rows(vec![(
		"c".to_string(),
		FieldType::from(ValueType::Utf8),
		(0..count).map(|_| Value::Utf8("x".repeat(16))).collect(),
	)])
	.expect("one utf8 column");
	rows.iter().map(|row| row.charge_size()).sum()
}

#[test]
fn charge_query_memory_delta_charges_and_rejects_over_budget() {
	let budget = MemoryBudget::new(ByteSize::from_kib(1));
	let mut charged = 0usize;

	let small_size = rows_charge(2);
	assert!(small_size < 1024, "two text rows must fit the 1 KiB budget, charged {small_size}");
	charge_query_memory_bytes(&budget, &mut charged, small_size).expect("small buffer fits under 1 KiB");
	let after_first = budget.used().as_bytes();
	assert!(after_first > 0, "charging a non-empty buffer must consume budget");
	assert_eq!(charged as u64, after_first, "charged must track exactly what the budget recorded");

	charge_query_memory_bytes(&budget, &mut charged, small_size).expect("re-charge of the same buffer is free");
	assert_eq!(budget.used().as_bytes(), after_first, "delta charging must not double count an unchanged buffer");

	let mut big_charged = 0usize;
	let big_size = rows_charge(4000);
	let err = charge_query_memory_bytes(&budget, &mut big_charged, big_size).unwrap_err();
	assert_eq!(err.0.code, "QUERY_006", "an over-budget charge must raise the memory-limit diagnostic");
}

#[cfg(reifydb_assertions)]
struct NegativeZeroNode {
	layout: RowLayout,
}

#[cfg(reifydb_assertions)]
impl NegativeZeroNode {
	fn new() -> Self {
		Self {
			layout: RowLayout::new(vec![LayoutColumn {
				name: "c".to_string(),
				field_type: FieldType::from(ValueType::Float64),
				slot: RowSlot::Base {
					base: 0,
					index: 0,
				},
			}]),
		}
	}
}

#[cfg(reifydb_assertions)]
impl QueryNode for NegativeZeroNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		// A -0.0 left in the stored bytes must reach the Box wrapper, since Row reads do no cleanup.
		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float64]);
		let mut builder = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
		shape.set::<f64>(&mut builder, 0, -0.0);
		let base = RowBase::new(builder.freeze_bytes(), shape, RowNumber(1));
		Ok(Next::Row(Row::new(smallvec![base], SmallVec::new())))
	}

	fn describe(&self) -> (&'static str, String) {
		("NegativeZeroNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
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
		io: None,
		returning: None,
	};
	let mut node: Box<dyn QueryNode> = Box::new(NegativeZeroNode::new());
	let _ = <Box<dyn QueryNode> as QueryNode>::next(&mut node, &mut Transaction::Admin(&mut txn), &mut ctx);
}
