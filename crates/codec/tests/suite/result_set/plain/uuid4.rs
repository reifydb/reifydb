// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, uuid::Uuid4, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Uuid4>) -> ColumnData {
	data(ValueType::Uuid4, v.into_iter().map(Value::Uuid4))
}

crate::plain_tests! {
	typical: vec![
		Uuid4(uuid::Uuid::nil()),
		Uuid4::generate(),
		Uuid4(uuid::Uuid::max()),
	],
	boundary: vec![
		Uuid4(uuid::Uuid::nil()),
		Uuid4(uuid::Uuid::max()),
	],
	single: Uuid4(uuid::Uuid::nil()),
}
