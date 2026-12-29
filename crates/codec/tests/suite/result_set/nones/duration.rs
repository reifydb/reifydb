// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, duration::Duration, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Duration>) -> ColumnData {
	data(ValueType::Duration, v.into_iter().map(Value::Duration))
}

crate::nones_tests! {
	values: vec![
		Duration::new(0, 0, 0).unwrap(),
		Duration::new(1, 2, 3_000_000_000).unwrap(),
		Duration::new(-1, -2, -3_000_000_000).unwrap(),
		Duration::new(12, 365, 86_400_000_000_000).unwrap(),
		Duration::new(-12, -365, -86_400_000_000_000).unwrap(),
	],
	inner_type: ValueType::Duration,
}
