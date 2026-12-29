// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, time::Time, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Time>) -> ColumnData {
	data(ValueType::Time, v.into_iter().map(Value::Time))
}

crate::delta_rle_tests! {
	constant_stride: (1..=500u64)
		.map(|i| Time::from_nanos_since_midnight(i * 1000).unwrap())
		.collect::<Vec<_>>(),
	descending_stride: (1..=500u64)
		.rev()
		.map(|i| Time::from_nanos_since_midnight(i * 1000).unwrap())
		.collect::<Vec<_>>(),
}
