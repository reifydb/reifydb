// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<bool>) -> ColumnData {
	data(ValueType::Bool, v.into_iter().map(Value::Bool))
}

crate::plain_tests! {
	typical: vec![true, false, true, true, false],
	boundary: vec![true, false],
	single: true,
}
