// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{blob::Blob, container::varlen_array::blob_array, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<Blob>) -> ColumnData {
	data(ValueType::Blob, blob_array(&v))
}

crate::dict_tests! {
	low_cardinality: {
		let mut v = Vec::new();
		for _ in 0..100 {
			v.push(Blob::new(vec![1, 2, 3]));
			v.push(Blob::new(vec![4, 5, 6]));
			v.push(Blob::new(vec![7, 8, 9]));
		}
		v
	},
	high_cardinality: (0..100u8).map(|i| Blob::new(vec![i, i.wrapping_add(1), i.wrapping_add(2)])).collect::<Vec<_>>(),
}
