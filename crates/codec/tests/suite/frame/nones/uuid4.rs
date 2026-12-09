// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{container::uuid_array::uuid4_array, uuid::Uuid4, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<Uuid4>) -> ColumnData {
	data(ValueType::Uuid4, uuid4_array(v))
}

crate::nones_tests! {
	values: vec![
		Uuid4(uuid::Uuid::nil()),
		Uuid4::generate(),
		Uuid4(uuid::Uuid::max()),
		Uuid4::generate(),
		Uuid4::generate(),
	],
	inner_type: ValueType::Uuid4,
}
