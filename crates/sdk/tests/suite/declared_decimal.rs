// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_sdk::flow::operator::view::{ColumnsView, RowView};
use reifydb_testing::sdk::{binding::Binding, laid::LaidRows};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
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
fn a_decimal_reads_with_its_column_precision_in_process_and_over_bytes() {
	// A guest reading the value's own precision in process but the declared one over bytes sees two decimals.
	let batch = batch();
	let price = Binding::ALL
		.map(|binding| binding.read_rows(&batch, |columns| columns.row(0).unwrap().decimal("price").unwrap()));

	assert_eq!(price[0].as_ref().map(Decimal::precision), Some(Precision::new(38)));
	assert_eq!(price[0], price[1]);
}
