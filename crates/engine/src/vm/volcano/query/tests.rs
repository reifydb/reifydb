// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use reifydb_codec::row::layout::{LayoutColumn, RowLayout};
#[cfg(reifydb_assertions)]
use reifydb_codec::row::{
	bytes::RowBuilder,
	shape::{RowFamily, RowShape},
	view::{Row, RowBase, RowSlot},
};
use reifydb_core::{
	util::budget::MemoryBudget,
	value::{batch::batch, column::factory::utf8},
};
#[cfg(reifydb_assertions)]
use reifydb_evaluate::stack::SymbolTable;
use reifydb_routine_abi::value_call::split_batch;
#[cfg(reifydb_assertions)]
use reifydb_test_harness::engine::create_test_admin_transaction;
#[cfg(reifydb_assertions)]
use reifydb_transaction::transaction::Transaction;
use reifydb_value::byte_size::ByteSize;
#[cfg(reifydb_assertions)]
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		identity::IdentityId,
		row_number::RowNumber,
		value_type::{ValueType, field::FieldType},
	},
};
#[cfg(reifydb_assertions)]
use smallvec::{SmallVec, smallvec};

use super::charge_query_memory_bytes;
#[cfg(reifydb_assertions)]
use super::{QueryContext, QueryNode, query_budget};
#[cfg(reifydb_assertions)]
use crate::vm::services::Services;

fn rows_charge(count: usize) -> usize {
	// Inline int32 overlay values hold no heap, so a 16 byte text value gives each row a real charge.
	let input = batch(vec![utf8("c", (0..count).map(|_| "x".repeat(16)))]).expect("one utf8 column");
	let (_, rows) = split_batch(&input).expect("a utf8 batch splits into rows");
	rows.iter().map(|row| row.charge_size()).sum()
}

#[test]
fn charge_query_memory_delta_charges_and_rejects_over_budget() {
	let budget = MemoryBudget::new(ByteSize::from_kib(1));
	let mut charged = 0usize;

	let small_size = rows_charge(4);
	assert!(small_size < 1024, "four text rows must fit the 1 KiB budget, charged {small_size}");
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

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		// A -0.0 left in the stored bytes must reach the Box wrapper, since Row reads do no cleanup.
		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float64]);
		let mut builder = shape.allocate_table();
		shape.set::<f64>(&mut builder, 0, -0.0);
		let base = RowBase::new(builder.freeze_bytes(), shape, RowNumber(1));
		Ok(Some(Row::new(smallvec![base], SmallVec::new())))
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
	let mut node: Box<dyn QueryNode> = Box::new(NegativeZeroNode::new());
	let _ = <Box<dyn QueryNode> as QueryNode>::next(&mut node, &mut Transaction::Admin(&mut txn), &mut ctx);
}

mod time_across_chunks {
	use std::vec::IntoIter;

	use arrow_array::{Array, RecordBatch};
	use reifydb_codec::row::{
		layout::{LayoutColumn, RowLayout},
		view::{Row, RowOverlayIndex, RowSlot},
	};
	use reifydb_evaluate::stack::SymbolTable;
	use reifydb_test_harness::engine::create_test_admin_transaction;
	use reifydb_transaction::transaction::Transaction;
	use reifydb_value::{
		error::ValueError,
		params::Params,
		value::{
			Value,
			datetime::DateTime,
			identity::IdentityId,
			system_columns::{SystemColumn, system_column},
			value_type::{ValueType, field::FieldType},
		},
	};
	use smallvec::{SmallVec, smallvec};

	use super::super::{QueryContext, QueryNode, collect_result, query_budget};
	use crate::vm::services::Services;

	const ROWS: usize = 300;
	const FIRST_CHUNK: usize = 256;

	struct TimedRows {
		layout: RowLayout,
		rows: IntoIter<Row>,
	}

	impl QueryNode for TimedRows {
		fn layout(&self) -> &RowLayout {
			&self.layout
		}

		fn next<'a>(
			&mut self,
			_rx: &mut Transaction<'a>,
			_ctx: &mut QueryContext,
		) -> Result<Option<Row>, ValueError> {
			Ok(self.rows.next())
		}
	}

	fn source(timed: impl Fn(usize) -> bool) -> Box<dyn QueryNode> {
		// No batch query mixes timed and untimed rows today, so a node stands in for a future source that does.
		let layout = RowLayout::new(vec![
			LayoutColumn {
				name: "v".to_string(),
				field_type: FieldType::from(ValueType::Int32),
				slot: overlay_slot(0),
			},
			LayoutColumn {
				name: SystemColumn::Time.name().to_string(),
				field_type: FieldType::from(ValueType::Option(Box::new(ValueType::DateTime))),
				slot: overlay_slot(1),
			},
		]);
		let rows: Vec<Row> = (0..ROWS)
			.map(|index| {
				let time = match timed(index) {
					true => Value::DateTime(DateTime::from_nanos(index as i64)),
					false => Value::none_of(ValueType::DateTime),
				};
				Row::new(SmallVec::new(), smallvec![Value::Int32(index as i32), time])
			})
			.collect();
		Box::new(TimedRows {
			layout,
			rows: rows.into_iter(),
		})
	}

	fn collect(mut node: Box<dyn QueryNode>) -> Result<RecordBatch, ValueError> {
		let services = Services::testing();
		let mut txn = create_test_admin_transaction();
		let mut ctx = QueryContext {
			services: services.clone(),
			source: None,
			batch_size: 1024,
			params: Params::default(),
			symbols: SymbolTable::new(),
			identity: IdentityId::system(),
			memory: query_budget(&services),
			statement: txn.context().statement,
		};
		collect_result(&mut node, &mut Transaction::Admin(&mut txn), &mut ctx)
	}

	#[test]
	fn a_result_whose_times_start_after_the_first_chunk_keeps_one_time_column() {
		// A chunk with no time must not drop #time while a later chunk keeps it, or the chunks cannot be
		// joined.
		let result = collect(source(|index| index >= FIRST_CHUNK)).expect("chunks of one layout always join");

		assert_eq!(result.num_rows(), ROWS);
		let time = system_column(&result, SystemColumn::Time).expect("some rows carry a time, so #time stays");
		assert_eq!(time.null_count(), FIRST_CHUNK, "rows of the first chunk read back as none");
	}

	#[test]
	fn a_result_where_no_row_carries_a_time_leaves_the_time_column_out() {
		// The whole result decides, as on trunk: no time on any row means no #time column.
		let result = collect(source(|_| false)).expect("the result collects");

		assert_eq!(result.num_rows(), ROWS);
		assert!(
			system_column(&result, SystemColumn::Time).is_none(),
			"no row carries a time, so #time is left out"
		);
	}

	fn overlay_slot(index: usize) -> RowSlot {
		RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
	}
}
