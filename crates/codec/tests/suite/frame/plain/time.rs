// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{container::temporal_array::time_array, time::Time, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<Time>) -> ColumnData {
	data(ValueType::Time, time_array(v))
}

crate::plain_tests! {
	typical: vec![
		Time::from_nanos_since_midnight(0).unwrap(),
		Time::from_nanos_since_midnight(43_200_000_000_000).unwrap(),
	],
	boundary: vec![
		Time::from_nanos_since_midnight(0).unwrap(),
		Time::from_nanos_since_midnight(86_399_999_999_999).unwrap(),
	],
	single: Time::from_nanos_since_midnight(0).unwrap(),
}
