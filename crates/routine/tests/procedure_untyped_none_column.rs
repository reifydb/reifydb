// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_schema::DataType;
use reifydb_codec::row::view::Row;
use reifydb_routine_abi::value_call::rows_batch;
use reifydb_value::value::{Value, value_type::ValueType};

fn row(value: Value) -> Row {
	Row::new(Default::default(), [value].into_iter().collect())
}

fn none_row() -> Row {
	row(Value::none_of(ValueType::Any))
}

#[test]
fn an_all_none_column_of_unknown_type_stays_an_untyped_none_column() {
	// Run-time procedures answered an Arrow Null column when no row had a value; a typed Any column there changes
	// how compares and arithmetic treat it.
	let columns = vec![("old_id".to_string(), ValueType::Option(Box::new(ValueType::Any)))];
	for rows in [vec![], vec![none_row()], vec![none_row(), none_row()]] {
		let batch = rows_batch(&columns, &rows).expect("the batch assembles");
		assert_eq!(batch.schema().field(0).data_type(), &DataType::Null, "rows: {}", rows.len());
		assert_eq!(batch.num_rows(), rows.len());
	}
}

#[test]
fn a_column_of_unknown_type_with_one_value_is_not_turned_into_a_none_column() {
	// The untyped none shortcut must fire only when every row is none, otherwise a defined value is lost.
	let columns = vec![("new_id".to_string(), ValueType::Option(Box::new(ValueType::Any)))];
	let rows = vec![none_row(), row(Value::Any(Box::new(Value::Int32(7))))];
	let batch = rows_batch(&columns, &rows).expect("the batch assembles");
	assert_ne!(batch.schema().field(0).data_type(), &DataType::Null);
}
