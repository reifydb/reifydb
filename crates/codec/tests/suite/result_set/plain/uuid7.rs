// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, uuid::Uuid7, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Uuid7>) -> ColumnData {
	data(ValueType::Uuid7, v.into_iter().map(Value::Uuid7))
}

crate::plain_tests! {
	typical: vec![
		Uuid7(uuid::Uuid::nil()),
		Uuid7(uuid::Uuid::max()),
	],
	boundary: vec![
		Uuid7(uuid::Uuid::nil()),
		Uuid7(uuid::Uuid::max()),
	],
	single: Uuid7(uuid::Uuid::nil()),
}
