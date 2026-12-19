// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::vec::IntoIter;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_testing_flow::rows::row_values;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		datetime::DateTime,
		identity::IdentityId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::{SmallVec, smallvec};

use super::QueryInput;
use crate::vm::{
	services::Services,
	volcano::query::{Next, QueryContext, QueryNode, query_budget},
};

const ROWS: usize = 300;
const UNTIMED: usize = 256;

struct TimedRows {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl QueryNode for TimedRows {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.next().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("TimedRows", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}

fn source(timed: impl Fn(usize) -> bool) -> Box<dyn QueryNode> {
	// No query mixes timed and untimed rows today, so a node stands in for a future source that does.
	let layout = RowLayout::new(vec![
		LayoutColumn {
			name: "v".to_string(),
			field_type: FieldType::from(ValueType::Int32),
			slot: overlay_slot(0),
		},
		LayoutColumn {
			name: SystemColumn::Time.name().to_string(),
			field_type: FieldType {
				optional: true,
				..FieldType::from(ValueType::DateTime)
			},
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

fn collect(node: Box<dyn QueryNode>) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let ctx = QueryContext {
		services: services.clone(),
		source: None,
		batch_size: 1024,
		params: Params::default(),
		symbols: SymbolTable::new(),
		identity: IdentityId::system(),
		memory: query_budget(&services),
		statement: txn.context().statement,
		io: None,
		returning: None,
	};
	let mut input = QueryInput::new(node, ctx);
	assert!(input.fill(&mut Transaction::Admin(&mut txn))?.is_none(), "the input never pauses");
	let (layout, rows) = input.finish();
	Ok(((*layout).clone(), rows))
}

#[test]
fn a_result_whose_times_start_late_keeps_the_time_column() {
	// Rows without a time must not drop #time while later rows carry one, or those times are lost.
	let (layout, rows) = collect(source(|index| index >= UNTIMED)).expect("the result collects");

	assert_eq!(rows.len(), ROWS);
	assert!(layout.position(SystemColumn::Time.name()).is_some(), "some rows carry a time, so #time stays");
	let nones = row_values(&layout, &rows, SystemColumn::Time.name())
		.iter()
		.filter(|value| matches!(value, Value::None { .. }))
		.count();
	assert_eq!(nones, UNTIMED, "rows before the first time read back as none");
}

#[test]
fn a_result_where_no_row_carries_a_time_leaves_the_time_column_out() {
	// The whole result decides: no time on any row means no #time column.
	let (layout, rows) = collect(source(|_| false)).expect("the result collects");

	assert_eq!(rows.len(), ROWS);
	assert!(layout.position(SystemColumn::Time.name()).is_none(), "no row carries a time, so #time is left out");
}
