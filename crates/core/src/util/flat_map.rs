// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{VecDeque, vec_deque},
	fmt::{self, Formatter},
	iter::Map,
	marker::PhantomData,
	mem,
};

use serde::{
	Deserialize, Deserializer, Serialize, Serializer,
	de::{Error, MapAccess, Visitor},
	ser::SerializeMap,
};

use crate::metrics::heap::HeapSize;

#[derive(Debug, Clone, PartialEq)]
pub struct FlatMap<K, V> {
	entries: VecDeque<(K, V)>,
}

pub type Iter<'a, K, V> = Map<vec_deque::Iter<'a, (K, V)>, fn(&'a (K, V)) -> (&'a K, &'a V)>;

pub struct Entry<'a, K, V> {
	entries: &'a mut VecDeque<(K, V)>,
	key: K,
	position: Result<usize, usize>,
}

pub struct FirstEntry<'a, K, V> {
	entries: &'a mut VecDeque<(K, V)>,
}

fn pair<K, V>(entry: &(K, V)) -> (&K, &V) {
	(&entry.0, &entry.1)
}

impl<K, V> Default for FlatMap<K, V> {
	fn default() -> Self {
		Self {
			entries: VecDeque::new(),
		}
	}
}

impl<K, V> FlatMap<K, V> {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn len(&self) -> usize {
		self.entries.len()
	}

	pub fn is_empty(&self) -> bool {
		self.entries.is_empty()
	}

	pub fn first_key_value(&self) -> Option<(&K, &V)> {
		self.entries.front().map(pair)
	}

	pub fn last_key_value(&self) -> Option<(&K, &V)> {
		self.entries.back().map(pair)
	}

	pub fn pop_first(&mut self) -> Option<(K, V)> {
		self.entries.pop_front()
	}

	pub fn first_entry(&mut self) -> Option<FirstEntry<'_, K, V>> {
		if self.entries.is_empty() {
			return None;
		}
		Some(FirstEntry {
			entries: &mut self.entries,
		})
	}

	pub fn iter(&self) -> Iter<'_, K, V> {
		self.entries.iter().map(pair as fn(&(K, V)) -> (&K, &V))
	}

	pub fn keys(&self) -> impl DoubleEndedIterator<Item = &K> + ExactSizeIterator {
		self.entries.iter().map(|(key, _)| key)
	}

	pub fn values(&self) -> impl DoubleEndedIterator<Item = &V> + ExactSizeIterator {
		self.entries.iter().map(|(_, value)| value)
	}

	pub fn into_keys(self) -> impl DoubleEndedIterator<Item = K> + ExactSizeIterator {
		self.entries.into_iter().map(|(key, _)| key)
	}
}

impl<K: Ord, V> FlatMap<K, V> {
	fn position(&self, key: &K) -> Result<usize, usize> {
		match self.entries.back() {
			None => Err(0),
			Some((last, _)) if last < key => Err(self.entries.len()),
			Some(_) => self.entries.binary_search_by(|(probe, _)| probe.cmp(key)),
		}
	}

	pub fn get(&self, key: &K) -> Option<&V> {
		self.position(key).ok().map(|index| &self.entries[index].1)
	}

	pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
		self.position(key).ok().map(|index| &mut self.entries[index].1)
	}

	pub fn contains_key(&self, key: &K) -> bool {
		self.position(key).is_ok()
	}

	pub fn insert(&mut self, key: K, value: V) -> Option<V> {
		match self.position(&key) {
			Ok(index) => Some(mem::replace(&mut self.entries[index].1, value)),
			Err(index) => {
				self.entries.insert(index, (key, value));
				None
			}
		}
	}

	pub fn remove(&mut self, key: &K) -> Option<V> {
		let index = self.position(key).ok()?;
		self.entries.remove(index).map(|(_, value)| value)
	}

	pub fn entry(&mut self, key: K) -> Entry<'_, K, V> {
		let position = self.position(&key);
		Entry {
			entries: &mut self.entries,
			key,
			position,
		}
	}
}

impl<'a, K, V> Entry<'a, K, V> {
	pub fn or_insert(self, value: V) -> &'a mut V {
		let index = match self.position {
			Ok(index) => index,
			Err(index) => {
				self.entries.insert(index, (self.key, value));
				index
			}
		};
		&mut self.entries[index].1
	}
}

impl<K, V> FirstEntry<'_, K, V> {
	pub fn key(&self) -> &K {
		&self.entries[0].0
	}

	pub fn get(&self) -> &V {
		&self.entries[0].1
	}

	pub fn remove_entry(self) -> (K, V) {
		self.entries.pop_front().expect("a first entry exists only for a non-empty map")
	}
}

impl<'a, K, V> IntoIterator for &'a FlatMap<K, V> {
	type Item = (&'a K, &'a V);
	type IntoIter = Iter<'a, K, V>;

	fn into_iter(self) -> Self::IntoIter {
		self.iter()
	}
}

impl<K, V> IntoIterator for FlatMap<K, V> {
	type Item = (K, V);
	type IntoIter = vec_deque::IntoIter<(K, V)>;

	fn into_iter(self) -> Self::IntoIter {
		self.entries.into_iter()
	}
}

impl<K: HeapSize, V: HeapSize> HeapSize for FlatMap<K, V> {
	fn heap_size(&self) -> usize {
		self.entries.capacity() * mem::size_of::<(K, V)>()
			+ self.entries.iter().map(|(key, value)| key.heap_size() + value.heap_size()).sum::<usize>()
	}
}

impl<K: Serialize, V: Serialize> Serialize for FlatMap<K, V> {
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		let mut map = serializer.serialize_map(Some(self.entries.len()))?;
		for (key, value) in &self.entries {
			map.serialize_entry(key, value)?;
		}
		map.end()
	}
}

struct FlatMapVisitor<K, V>(PhantomData<(K, V)>);

impl<'de, K: Deserialize<'de> + Ord, V: Deserialize<'de>> Visitor<'de> for FlatMapVisitor<K, V> {
	type Value = FlatMap<K, V>;

	fn expecting(&self, formatter: &mut Formatter) -> fmt::Result {
		formatter.write_str("a map with strictly ascending keys")
	}

	fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
		let mut entries: VecDeque<(K, V)> = VecDeque::with_capacity(access.size_hint().unwrap_or(0));
		while let Some(entry) = access.next_entry::<K, V>()? {
			if entries.back().is_some_and(|(last, _)| *last >= entry.0) {
				return Err(A::Error::custom(
					"flat map keys must be strictly ascending; a row that breaks the order is corrupt",
				));
			}
			entries.push_back(entry);
		}
		Ok(FlatMap {
			entries,
		})
	}
}

impl<'de, K: Deserialize<'de> + Ord, V: Deserialize<'de>> Deserialize<'de> for FlatMap<K, V> {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		deserializer.deserialize_map(FlatMapVisitor(PhantomData))
	}
}

#[cfg(test)]
mod tests {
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
		// a container that orders, replaces or pops differently silently changes what a window emits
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
				_ => assert_eq!(
					map.insert(key, step),
					model.insert(key, step),
					"insert at step {step}"
				),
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
		// a second entry for one key would double count that slot in every fold over the tail
		let mut map = flat(&[(1, 10), (2, 20)]);
		assert_eq!(map.insert(2, 21), Some(20));
		assert_eq!(map.len(), 2);
		assert_eq!(map.get(&2), Some(&21));
	}

	#[test]
	fn an_out_of_order_insert_lands_in_key_order() {
		// a late event appended at the end would make open and close read the wrong entry
		let map = flat(&[(5, 50), (9, 90), (7, 70), (1, 10)]);
		assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![1, 5, 7, 9]);
		assert_eq!(map.values().copied().collect::<Vec<_>>(), vec![10, 50, 70, 90]);
		assert_eq!(map.values().next_back(), Some(&90));
	}

	#[test]
	fn pop_first_takes_the_smallest_key() {
		// aging must drop the oldest slot, never a newer one
		let mut map = flat(&[(3, 30), (1, 10), (2, 20)]);
		assert_eq!(map.pop_first(), Some((1, 10)));
		assert_eq!(map.first_key_value(), Some((&2, &20)));
		assert_eq!(flat(&[]).pop_first(), None);
	}

	#[test]
	fn first_entry_reads_and_removes_only_the_smallest_key() {
		// sealing peeks the oldest slot and removes it only when it is old enough; any other entry seals too
		// early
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
		// the window end stamp comes from this entry; an insertion-order answer would stamp a late row's time
		let map = flat(&[(5, 50), (9, 90), (7, 70)]);
		assert_eq!(map.last_key_value(), Some((&9, &90)));
		assert_eq!(flat(&[]).last_key_value(), None);
	}

	#[test]
	fn removing_a_missing_key_changes_nothing() {
		// a retraction for an already aged slot must not remove a neighbour
		let mut map = flat(&[(1, 10), (3, 30)]);
		assert_eq!(map.remove(&2), None);
		assert_eq!(map.remove(&4), None);
		assert_eq!(map.len(), 2);
	}

	#[test]
	fn get_mut_changes_only_the_named_entry() {
		// a write through the wrong index would corrupt a neighbouring slot
		let mut map = flat(&[(1, 10), (2, 20), (3, 30)]);
		*map.get_mut(&2).expect("key 2 is held") += 5;
		assert_eq!(map.get_mut(&4), None);
		assert_eq!(map.into_iter().collect::<Vec<_>>(), vec![(1, 10), (2, 25), (3, 30)]);
	}

	#[test]
	fn entry_or_insert_keeps_a_held_value_and_inserts_a_missing_one_in_order() {
		// overwriting a held value here would reset a slot's running sums
		let mut map = flat(&[(1, 10), (5, 50)]);
		*map.entry(5).or_insert(0) += 1;
		*map.entry(3).or_insert(30) += 1;
		assert_eq!(map.into_iter().collect::<Vec<_>>(), vec![(1, 10), (3, 31), (5, 51)]);
	}

	#[test]
	fn into_keys_yields_keys_in_order_from_both_ends() {
		// the last drained key is taken as the sealed high mark, so it must be the largest
		let map = flat(&[(2, 20), (9, 90), (4, 40)]);
		assert_eq!(map.clone().into_keys().next_back(), Some(9));
		assert_eq!(map.into_keys().collect::<Vec<_>>(), vec![2, 4, 9]);
	}

	#[test]
	fn a_borrowed_loop_visits_entries_in_key_order() {
		// absorb merges two tails in this order; any other order ages the wrong slots
		let map = flat(&[(3, 30), (1, 10)]);
		let mut seen = Vec::new();
		for (key, value) in &map {
			seen.push((*key, *value));
		}
		assert_eq!(seen, vec![(1, 10), (3, 30)]);
	}

	#[test]
	fn it_encodes_to_exactly_the_bytes_of_a_btreemap() {
		// any difference in the bytes makes rows written before the swap unreadable
		let pairs = [(7u64, -1i64), (1, 10), (300, 3000), (2, 0)];
		let model: BTreeMap<u64, i64> = pairs.iter().copied().collect();
		assert_eq!(encoded(&flat(&pairs)), encoded(&model));
		assert_eq!(encoded(&flat(&[])), encoded(&BTreeMap::<u64, i64>::new()));
	}

	#[test]
	fn it_decodes_a_row_written_from_a_btreemap() {
		// state stored by the tree must load unchanged after the swap
		let model: BTreeMap<u64, i64> = [(4, 40), (1, 10), (9, 90)].into_iter().collect();
		let decoded: FlatMap<u64, i64> = from_bytes(&encoded(&model)).expect("a tree row decodes");
		assert!(decoded.iter().eq(model.iter()));
	}

	#[test]
	fn decoding_descending_keys_is_refused() {
		// an unsorted row must never load, otherwise binary search answers wrongly without any error
		let bytes = encoded(&vec![(2u64, 20i64), (1, 10)]);
		assert!(from_bytes::<FlatMap<u64, i64>>(&bytes).is_err());
	}

	#[test]
	fn decoding_a_repeated_key_is_refused() {
		// a duplicate key must never load, otherwise one slot is counted twice
		let bytes = encoded(&vec![(1u64, 10i64), (1, 11)]);
		assert!(from_bytes::<FlatMap<u64, i64>>(&bytes).is_err());
	}

	#[test]
	fn heap_size_covers_the_reserved_block_and_the_nested_heap_of_each_value() {
		// a size that ignores nested heap lets a window's state escape the memory budget
		let mut map: FlatMap<u64, Vec<u64>> = FlatMap::new();
		map.insert(1, Vec::with_capacity(8));
		let block = map.heap_size() - 8 * size_of::<u64>();
		assert!(block >= size_of::<(u64, Vec<u64>)>());
		assert_eq!(FlatMap::<u64, u64>::new().heap_size(), 0);
	}
}
