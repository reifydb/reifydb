// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{VecDeque, vec_deque},
	fmt::{self, Formatter},
	iter::FusedIterator,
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

pub struct Iter<'a, K, V> {
	entries: vec_deque::Iter<'a, (K, V)>,
}

pub struct Entry<'a, K, V> {
	entries: &'a mut VecDeque<(K, V)>,
	key: K,
	position: Result<usize, usize>,
}

pub struct FirstEntry<'a, K, V> {
	entries: &'a mut VecDeque<(K, V)>,
}

pub struct Keys<'a, K, V> {
	entries: vec_deque::Iter<'a, (K, V)>,
}

pub struct Values<'a, K, V> {
	entries: vec_deque::Iter<'a, (K, V)>,
}

pub struct IntoKeys<K, V> {
	entries: vec_deque::IntoIter<(K, V)>,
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
		Iter {
			entries: self.entries.iter(),
		}
	}

	pub fn keys(&self) -> Keys<'_, K, V> {
		Keys {
			entries: self.entries.iter(),
		}
	}

	pub fn values(&self) -> Values<'_, K, V> {
		Values {
			entries: self.entries.iter(),
		}
	}

	pub fn into_keys(self) -> IntoKeys<K, V> {
		IntoKeys {
			entries: self.entries.into_iter(),
		}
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

impl<'a, K, V> Iterator for Iter<'a, K, V> {
	type Item = (&'a K, &'a V);

	fn next(&mut self) -> Option<(&'a K, &'a V)> {
		self.entries.next().map(pair)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.entries.size_hint()
	}

	fn fold<B, F>(self, init: B, step: F) -> B
	where
		F: FnMut(B, (&'a K, &'a V)) -> B,
	{
		self.entries.map(pair).fold(init, step)
	}
}

impl<'a, K, V> DoubleEndedIterator for Iter<'a, K, V> {
	fn next_back(&mut self) -> Option<(&'a K, &'a V)> {
		self.entries.next_back().map(pair)
	}

	fn rfold<B, F>(self, init: B, step: F) -> B
	where
		F: FnMut(B, (&'a K, &'a V)) -> B,
	{
		self.entries.map(pair).rfold(init, step)
	}
}

impl<K, V> ExactSizeIterator for Iter<'_, K, V> {
	fn len(&self) -> usize {
		self.entries.len()
	}
}

impl<K, V> FusedIterator for Iter<'_, K, V> {}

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

impl<'a, K, V> Iterator for Keys<'a, K, V> {
	type Item = &'a K;

	fn next(&mut self) -> Option<&'a K> {
		self.entries.next().map(|(key, _)| key)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.entries.size_hint()
	}
}

impl<K, V> DoubleEndedIterator for Keys<'_, K, V> {
	fn next_back(&mut self) -> Option<Self::Item> {
		self.entries.next_back().map(|(key, _)| key)
	}
}

impl<K, V> ExactSizeIterator for Keys<'_, K, V> {
	fn len(&self) -> usize {
		self.entries.len()
	}
}

impl<'a, K, V> Iterator for Values<'a, K, V> {
	type Item = &'a V;

	fn next(&mut self) -> Option<&'a V> {
		self.entries.next().map(|(_, value)| value)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.entries.size_hint()
	}
}

impl<K, V> DoubleEndedIterator for Values<'_, K, V> {
	fn next_back(&mut self) -> Option<Self::Item> {
		self.entries.next_back().map(|(_, value)| value)
	}
}

impl<K, V> ExactSizeIterator for Values<'_, K, V> {
	fn len(&self) -> usize {
		self.entries.len()
	}
}

impl<K, V> Iterator for IntoKeys<K, V> {
	type Item = K;

	fn next(&mut self) -> Option<K> {
		self.entries.next().map(|(key, _)| key)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.entries.size_hint()
	}
}

impl<K, V> DoubleEndedIterator for IntoKeys<K, V> {
	fn next_back(&mut self) -> Option<K> {
		self.entries.next_back().map(|(key, _)| key)
	}
}

impl<K, V> ExactSizeIterator for IntoKeys<K, V> {
	fn len(&self) -> usize {
		self.entries.len()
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
mod tests;
