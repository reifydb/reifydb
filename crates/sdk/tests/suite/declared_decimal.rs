// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_sdk::flow::operator::{
	change::BorrowedChange,
	extern_c::binding::{arena::Arena, marshal::InputShapes},
	view::{ColumnsView, RowView, in_process::InProcessColumnsView},
};
use reifydb_testing::sdk::laid::LaidRows;
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	datetime::DateTime,
	decimal::Decimal,
	value_type::{ValueType, field::FieldType},
};

fn batch() -> LaidRows {
	let layout = RowLayout::overlay([(
		"price".to_string(),
		FieldType::from(ValueType::Decimal {
			precision: Precision::new(38),
			scale: Scale::new(2),
		}),
	)])
	.unwrap();
	let row =
		Row::new(Default::default(), [Value::Decimal(Decimal::parse("-1.25").unwrap())].into_iter().collect());
	LaidRows::new(vec![row], layout)
}

#[test]
fn a_decimal_reads_with_its_column_precision_in_process_and_through_extern_c() {
	// A guest reading the value's own precision in process but the declared one over extern-c sees two decimals.
	let batch = batch();
	let in_process = InProcessColumnsView::from(&batch).row(0).unwrap().decimal("price").unwrap();
	let change = Change::from_flow(
		OperatorId(1),
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(batch.rows().to_vec())],
		DateTime::default(),
	);
	let mut shapes = InputShapes::new(batch.layout().clone(), &HashMap::new()).unwrap();
	let mut arena = Arena::new();
	let extern_c = arena.marshal_change(&change, &mut shapes).unwrap();
	// SAFETY: `extern_c` points into `arena`, which outlives every read below.
	let borrowed = unsafe { BorrowedChange::from_raw(&extern_c) }.unwrap();
	let columns = borrowed.diffs().next().expect("one diff").post();
	let through_extern_c = columns.row(0).unwrap().decimal("price").unwrap();

	assert_eq!(in_process.as_ref().map(Decimal::precision), Some(Precision::new(38)));
	assert_eq!(in_process, through_extern_c);
}
