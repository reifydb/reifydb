// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, uuid::Uuid7, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Uuid7>) -> ColumnData {
	data(ValueType::Uuid7, v.into_iter().map(Value::Uuid7))
}

crate::nones_tests! {
	values: vec![
		Uuid7(uuid::Uuid::nil()),
		Uuid7(uuid::Uuid::max()),
		Uuid7(uuid::Uuid::from_u128(1)),
		Uuid7(uuid::Uuid::from_u128(42)),
		Uuid7(uuid::Uuid::from_u128(u128::MAX - 1)),
	],
	inner_type: ValueType::Uuid7,
}
