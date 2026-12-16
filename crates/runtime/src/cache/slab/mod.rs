// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, hash::Hash, mem, slice::Iter};

struct SlabNode<K, V> {
	key: K,
	value: V,
	prev: Option<usize>,
	next: Option<usize>,
}

pub struct SlabLru<K, V> {
	map: HashMap<K, usize>,
	nodes: Vec<Option<SlabNode<K, V>>>,
	free: Vec<usize>,
	head: Option<usize>,
	tail: Option<usize>,
	capacity: usize,
}

pub struct SlabValues<'slab, K, V> {
	nodes: Iter<'slab, Option<SlabNode<K, V>>>,
}

pub struct SlabKeys<'slab, K, V> {
	nodes: Iter<'slab, Option<SlabNode<K, V>>>,
}

impl<K: Hash + Eq + Clone, V: Clone> SlabLru<K, V> {
	pub fn new(capacity: usize) -> Self {
		assert!(capacity > 0, "LRU cache capacity must be greater than 0");
		Self {
			map: HashMap::new(),
			nodes: Vec::new(),
			free: Vec::new(),
			head: None,
			tail: None,
			capacity,
		}
	}

	pub fn unbounded() -> Self {
		Self::new(usize::MAX)
	}

	pub fn get(&mut self, key: &K) -> Option<V> {
		if let Some(&idx) = self.map.get(key) {
			self.move_to_front(idx);
			Some(self.node(idx).value.clone())
		} else {
			None
		}
	}

	pub fn put(&mut self, key: K, value: V) -> Option<V> {
		if let Some(&idx) = self.map.get(&key) {
			let old = mem::replace(&mut self.node_mut(idx).value, value);
			self.move_to_front(idx);
			return Some(old);
		}

		if self.map.len() >= self.capacity {
			self.evict_tail();
		}

		let idx = self.alloc_node(key.clone(), value);
		self.map.insert(key, idx);
		self.push_front(idx);
		None
	}

	pub fn remove(&mut self, key: &K) -> Option<V> {
		if let Some(idx) = self.map.remove(key) {
			self.unlink(idx);
			self.free.push(idx);
			self.nodes[idx].take().map(|node| node.value)
		} else {
			None
		}
	}

	pub fn pop_tail(&mut self) -> Option<(K, V)> {
		let idx = self.tail?;
		self.unlink(idx);
		let node = self.nodes[idx].take()?;
		self.map.remove(&node.key);
		self.free.push(idx);
		Some((node.key, node.value))
	}

	pub fn contains_key(&self, key: &K) -> bool {
		self.map.contains_key(key)
	}

	pub fn clear(&mut self) {
		self.map.clear();
		self.nodes.clear();
		self.free.clear();
		self.head = None;
		self.tail = None;
	}

	pub fn len(&self) -> usize {
		self.map.len()
	}

	pub fn is_empty(&self) -> bool {
		self.map.is_empty()
	}

	pub fn capacity(&self) -> usize {
		self.capacity
	}

	pub fn values(&self) -> SlabValues<'_, K, V> {
		SlabValues {
			nodes: self.nodes.iter(),
		}
	}

	pub fn keys(&self) -> SlabKeys<'_, K, V> {
		SlabKeys {
			nodes: self.nodes.iter(),
		}
	}

	pub const fn entry_struct_bytes() -> usize {
		mem::size_of::<Option<SlabNode<K, V>>>() + mem::size_of::<K>() + mem::size_of::<usize>() * 2
	}

	pub fn struct_bytes(&self) -> usize {
		self.nodes.capacity() * Self::entry_struct_bytes() + self.free.capacity() * mem::size_of::<usize>()
	}

	fn node(&self, idx: usize) -> &SlabNode<K, V> {
		self.nodes[idx].as_ref().expect("occupied slab slot")
	}

	fn node_mut(&mut self, idx: usize) -> &mut SlabNode<K, V> {
		self.nodes[idx].as_mut().expect("occupied slab slot")
	}

	fn alloc_node(&mut self, key: K, value: V) -> usize {
		let node = SlabNode {
			key,
			value,
			prev: None,
			next: None,
		};
		if let Some(idx) = self.free.pop() {
			self.nodes[idx] = Some(node);
			idx
		} else {
			self.nodes.push(Some(node));
			self.nodes.len() - 1
		}
	}

	fn evict_tail(&mut self) {
		if let Some(idx) = self.tail {
			self.unlink(idx);
			if let Some(node) = self.nodes[idx].take() {
				self.map.remove(&node.key);
			}
			self.free.push(idx);
		}
	}

	fn push_front(&mut self, idx: usize) {
		let head = self.head;
		{
			let node = self.node_mut(idx);
			node.prev = None;
			node.next = head;
		}
		if let Some(h) = head {
			self.node_mut(h).prev = Some(idx);
		}
		self.head = Some(idx);
		if self.tail.is_none() {
			self.tail = Some(idx);
		}
	}

	fn unlink(&mut self, idx: usize) {
		let (prev, next) = {
			let node = self.node(idx);
			(node.prev, node.next)
		};
		match prev {
			Some(p) => self.node_mut(p).next = next,
			None => self.head = next,
		}
		match next {
			Some(n) => self.node_mut(n).prev = prev,
			None => self.tail = prev,
		}
		let node = self.node_mut(idx);
		node.prev = None;
		node.next = None;
	}

	fn move_to_front(&mut self, idx: usize) {
		if self.head == Some(idx) {
			return;
		}
		self.unlink(idx);
		self.push_front(idx);
	}
}

impl<'slab, K, V> Iterator for SlabValues<'slab, K, V> {
	type Item = &'slab V;

	fn next(&mut self) -> Option<&'slab V> {
		self.nodes.find_map(|slot| slot.as_ref().map(|node| &node.value))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.nodes.size_hint();
		(0, upper)
	}
}

impl<'slab, K, V> Iterator for SlabKeys<'slab, K, V> {
	type Item = &'slab K;

	fn next(&mut self) -> Option<&'slab K> {
		self.nodes.find_map(|slot| slot.as_ref().map(|node| &node.key))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.nodes.size_hint();
		(0, upper)
	}
}

#[cfg(test)]
mod tests;
