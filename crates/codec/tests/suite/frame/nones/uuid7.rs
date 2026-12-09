// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{container::uuid_array::uuid7_array, uuid::Uuid7, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<Uuid7>) -> ColumnData {
	data(ValueType::Uuid7, uuid7_array(v))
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
