// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{container::temporal_array::date_array, date::Date, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<Date>) -> ColumnData {
	data(ValueType::Date, date_array(v))
}

crate::delta_tests! {
	ascending: (0..200).map(|i| Date::from_days_since_epoch(18000 + i).unwrap()).collect::<Vec<_>>(),
	descending: (0..200).rev().map(|i| Date::from_days_since_epoch(18000 + i).unwrap()).collect::<Vec<_>>(),
	unsorted: {
		let mut v: Vec<i32> = (0..200).collect::<Vec<_>>();
		// A closed-form permutation rather than an RNG, so the fixture stays reproducible.
		for i in 0..200 {
			let j = (i * 7 + 13) % 200;
			v.swap(i as usize, j as usize);
		}
		v.into_iter().map(|d| Date::from_days_since_epoch(18000 + d).unwrap()).collect::<Vec<_>>()
	},
}
