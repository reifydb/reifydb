// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, blob::Blob, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<Blob>) -> ColumnData {
	data(ValueType::Blob, v.into_iter().map(Value::Blob))
}

crate::nones_tests! {
	values: vec![
		Blob::new(vec![1, 2, 3]),
		Blob::new(vec![]),
		Blob::new(vec![255; 100]),
		Blob::new(vec![0]),
		Blob::new(vec![7, 7, 7]),
	],
	inner_type: ValueType::Blob,
}
