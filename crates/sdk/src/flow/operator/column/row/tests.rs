// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use super::OutputRows;

#[derive(Debug, PartialEq)]
struct Pair {
	a: u64,
	b: u64,
}

row!(Pair {
	a: u64,
	b: u64
});

#[test]
fn a_single_row_yields_exactly_one_item_with_no_key() {
	let items: Vec<_> = Pair {
		a: 1,
		b: 2,
	}
	.rows()
	.collect();

	assert_eq!(items.len(), 1);
	assert_eq!(items[0].0, None);
	assert_eq!(
		items[0].1,
		Pair {
			a: 1,
			b: 2
		}
	);
}

#[test]
fn a_keyed_map_yields_one_item_per_entry_in_key_order_each_with_its_key() {
	let mut map = BTreeMap::new();
	for (key, a) in [(3u32, 30u64), (1, 10), (2, 20)] {
		map.insert(
			key,
			Pair {
				a,
				b: 0,
			},
		);
	}

	let items: Vec<_> = map.rows().collect();

	assert_eq!(items.iter().map(|(key, _)| *key).collect::<Vec<_>>(), vec![Some(1), Some(2), Some(3)]);
	assert_eq!(items.iter().map(|(_, row)| row.a).collect::<Vec<_>>(), vec![10, 20, 30]);
}
