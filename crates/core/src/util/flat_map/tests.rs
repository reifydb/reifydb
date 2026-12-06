// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use postcard::{from_bytes, to_extend};
use serde::Serialize;

use super::FlatMap;
use crate::metrics::heap::HeapSize;

fn encoded<T: Serialize>(value: &T) -> Vec<u8> {
	to_extend(value, Vec::new()).expect("test value encodes")
}

fn flat(pairs: &[(u64, i64)]) -> FlatMap<u64, i64> {
	let mut map = FlatMap::new();
	for (key, value) in pairs {
		map.insert(*key, *value);
	}
	map
}

#[test]
fn random_inserts_removes_and_pops_match_a_btreemap() {
	let mut map: FlatMap<u64, i64> = FlatMap::new();
	let mut model: BTreeMap<u64, i64> = BTreeMap::new();
	let mut state = 0x9E37_79B9_7F4A_7C15u64;
	for step in 0..4000i64 {
		state ^= state << 13;
		state ^= state >> 7;
		state ^= state << 17;
		let key = state % 97;
		match state % 7 {
			0 => assert_eq!(map.remove(&key), model.remove(&key), "remove at step {step}"),
			1 => assert_eq!(map.pop_first(), model.pop_first(), "pop at step {step}"),
			_ => assert_eq!(map.insert(key, step), model.insert(key, step), "insert at step {step}"),
		}
		assert_eq!(map.len(), model.len(), "length at step {step}");
		assert_eq!(map.is_empty(), model.is_empty(), "emptiness at step {step}");
		assert_eq!(map.get(&key), model.get(&key), "lookup at step {step}");
		assert_eq!(map.contains_key(&key), model.contains_key(&key), "membership at step {step}");
		assert_eq!(map.first_key_value(), model.first_key_value(), "first at step {step}");
		assert_eq!(map.last_key_value(), model.last_key_value(), "last at step {step}");
		assert!(map.iter().eq(model.iter()), "order at step {step}");
	}
}

#[test]
fn an_insert_on_a_held_key_replaces_its_value() {
	let mut map = flat(&[(1, 10), (2, 20)]);
	assert_eq!(map.insert(2, 21), Some(20));
	assert_eq!(map.len(), 2);
	assert_eq!(map.get(&2), Some(&21));
}

#[test]
fn an_out_of_order_insert_lands_in_key_order() {
	let map = flat(&[(5, 50), (9, 90), (7, 70), (1, 10)]);
	assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![1, 5, 7, 9]);
	assert_eq!(map.values().copied().collect::<Vec<_>>(), vec![10, 50, 70, 90]);
	assert_eq!(map.values().next_back(), Some(&90));
}

#[test]
fn pop_first_takes_the_smallest_key() {
	let mut map = flat(&[(3, 30), (1, 10), (2, 20)]);
	assert_eq!(map.pop_first(), Some((1, 10)));
	assert_eq!(map.first_key_value(), Some((&2, &20)));
	assert_eq!(flat(&[]).pop_first(), None);
}

#[test]
fn first_entry_reads_and_removes_only_the_smallest_key() {
	let mut map = flat(&[(3, 30), (1, 10), (2, 20)]);
	let oldest = map.first_entry().expect("the map holds entries");
	assert_eq!((*oldest.key(), *oldest.get()), (1, 10));
	assert_eq!(map.len(), 3);
	assert_eq!(map.first_entry().expect("the map holds entries").remove_entry(), (1, 10));
	assert_eq!(map.first_key_value(), Some((&2, &20)));
	assert!(flat(&[]).first_entry().is_none());
}

#[test]
fn last_key_value_is_the_largest_key() {
	let map = flat(&[(5, 50), (9, 90), (7, 70)]);
	assert_eq!(map.last_key_value(), Some((&9, &90)));
	assert_eq!(flat(&[]).last_key_value(), None);
}

#[test]
fn removing_a_missing_key_changes_nothing() {
	let mut map = flat(&[(1, 10), (3, 30)]);
	assert_eq!(map.remove(&2), None);
	assert_eq!(map.remove(&4), None);
	assert_eq!(map.len(), 2);
}

#[test]
fn get_mut_changes_only_the_named_entry() {
	let mut map = flat(&[(1, 10), (2, 20), (3, 30)]);
	*map.get_mut(&2).expect("key 2 is held") += 5;
	assert_eq!(map.get_mut(&4), None);
	assert_eq!(map.into_iter().collect::<Vec<_>>(), vec![(1, 10), (2, 25), (3, 30)]);
}

#[test]
fn entry_or_insert_keeps_a_held_value_and_inserts_a_missing_one_in_order() {
	let mut map = flat(&[(1, 10), (5, 50)]);
	*map.entry(5).or_insert(0) += 1;
	*map.entry(3).or_insert(30) += 1;
	assert_eq!(map.into_iter().collect::<Vec<_>>(), vec![(1, 10), (3, 31), (5, 51)]);
}

#[test]
fn into_keys_yields_keys_in_order_from_both_ends() {
	let map = flat(&[(2, 20), (9, 90), (4, 40)]);
	assert_eq!(map.clone().into_keys().next_back(), Some(9));
	assert_eq!(map.into_keys().collect::<Vec<_>>(), vec![2, 4, 9]);
}

#[test]
fn a_borrowed_loop_visits_entries_in_key_order() {
	let map = flat(&[(3, 30), (1, 10)]);
	let mut seen = Vec::new();
	for (key, value) in &map {
		seen.push((*key, *value));
	}
	assert_eq!(seen, vec![(1, 10), (3, 30)]);
}

#[test]
fn it_encodes_to_exactly_the_bytes_of_a_btreemap() {
	let pairs = [(7u64, -1i64), (1, 10), (300, 3000), (2, 0)];
	let model: BTreeMap<u64, i64> = pairs.iter().copied().collect();
	assert_eq!(encoded(&flat(&pairs)), encoded(&model));
	assert_eq!(encoded(&flat(&[])), encoded(&BTreeMap::<u64, i64>::new()));
}

#[test]
fn it_decodes_a_row_written_from_a_btreemap() {
	let model: BTreeMap<u64, i64> = [(4, 40), (1, 10), (9, 90)].into_iter().collect();
	let decoded: FlatMap<u64, i64> = from_bytes(&encoded(&model)).expect("a tree row decodes");
	assert!(decoded.iter().eq(model.iter()));
}

#[test]
fn decoding_descending_keys_is_refused() {
	let bytes = encoded(&vec![(2u64, 20i64), (1, 10)]);
	assert!(from_bytes::<FlatMap<u64, i64>>(&bytes).is_err());
}

#[test]
fn decoding_a_repeated_key_is_refused() {
	let bytes = encoded(&vec![(1u64, 10i64), (1, 11)]);
	assert!(from_bytes::<FlatMap<u64, i64>>(&bytes).is_err());
}

#[test]
fn heap_size_covers_the_reserved_block_and_the_nested_heap_of_each_value() {
	let mut map: FlatMap<u64, Vec<u64>> = FlatMap::new();
	map.insert(1, Vec::with_capacity(8));
	let block = map.heap_size() - 8 * size_of::<u64>();
	assert!(block >= size_of::<(u64, Vec<u64>)>());
	assert_eq!(FlatMap::<u64, u64>::new().heap_size(), 0);
}
