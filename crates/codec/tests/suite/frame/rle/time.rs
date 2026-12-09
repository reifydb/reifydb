// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::repeat_n;

use reifydb_value::value::{container::temporal_array::time_array, time::Time, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<Time>) -> ColumnData {
	data(ValueType::Time, time_array(v))
}

crate::rle_tests! {
	repeated: {
		let mut v = Vec::new();
		for nanos in [0u64, 10_000_000_000, 20_000_000_000, 30_000_000_000, 40_000_000_000] {
			let t = Time::from_nanos_since_midnight(nanos).unwrap();
			v.extend(repeat_n(t, 100));
		}
		v
	},
	unique: (0..100).map(|i| Time::from_nanos_since_midnight(i * 800_000_000).unwrap()).collect::<Vec<_>>(),
}
