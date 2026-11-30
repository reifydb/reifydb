// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, fmt::Debug, hash::Hash, ops::Bound};

use reifydb_codec::key::encoded::EncodedKey;
pub use reifydb_macro::{KeyCodec, KeyLayout};

use crate::metrics::heap::HeapSize;

pub mod direction;
pub mod key;
pub mod layout;
pub mod range;

pub trait Key: Clone + Ord + Hash + Debug + HeapSize + Send + Sync + 'static {}

impl<T> Key for T where T: Clone + Ord + Hash + Debug + HeapSize + Send + Sync + 'static {}

pub trait BoundedKey: Key {
	fn low() -> Self;
}

pub trait DenseKey: Key {
	fn successor(&self) -> Option<Self>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edge<K> {
	Bottom,
	Key(K),
	AfterKey(K),
	Top,
}

impl<K: HeapSize> HeapSize for Edge<K> {
	fn heap_size(&self) -> usize {
		match self {
			Edge::Key(key) | Edge::AfterKey(key) => key.heap_size(),
			Edge::Bottom | Edge::Top => 0,
		}
	}
}

impl<K: DenseKey> Edge<K> {
	pub fn just_past(key: &K) -> Self {
		match key.successor() {
			Some(next) => Edge::Key(next),
			None => Edge::AfterKey(key.clone()),
		}
	}
}

impl<K: Clone> Edge<K> {
	pub fn lower_bound(&self) -> Option<Bound<K>> {
		match self {
			Edge::Bottom => Some(Bound::Unbounded),
			Edge::Key(key) => Some(Bound::Included(key.clone())),
			Edge::AfterKey(key) => Some(Bound::Excluded(key.clone())),
			Edge::Top => None,
		}
	}

	pub fn upper_bound(&self) -> Option<Bound<K>> {
		match self {
			Edge::Bottom => None,
			Edge::Key(key) => Some(Bound::Excluded(key.clone())),
			Edge::AfterKey(key) => Some(Bound::Included(key.clone())),
			Edge::Top => Some(Bound::Unbounded),
		}
	}
}

impl<K: BoundedKey> Edge<K> {
	pub fn anchor(&self) -> Option<K> {
		match self {
			Edge::Bottom => Some(K::low()),
			Edge::Key(key) | Edge::AfterKey(key) => Some(key.clone()),
			Edge::Top => None,
		}
	}

	pub fn lowest(&self) -> Option<K> {
		match self {
			Edge::Bottom => Some(K::low()),
			Edge::Key(key) => Some(key.clone()),
			Edge::AfterKey(_) | Edge::Top => None,
		}
	}
}

impl Edge<OpaqueKey> {
	pub fn of(key: impl AsRef<[u8]>) -> Self {
		Edge::Key(EncodedKey::new(key))
	}
}

impl<K: Ord> Edge<K> {
	pub fn cmp_key(&self, key: &K) -> Ordering {
		match self {
			Edge::Bottom => Ordering::Less,
			Edge::Key(edge) => edge.cmp(key),
			Edge::AfterKey(edge) => match edge.cmp(key) {
				Ordering::Less => Ordering::Less,
				Ordering::Equal | Ordering::Greater => Ordering::Greater,
			},
			Edge::Top => Ordering::Greater,
		}
	}

	pub fn covers(&self, key: &K) -> bool {
		self.cmp_key(key) == Ordering::Greater
	}

	pub fn admits(&self, key: &K) -> bool {
		self.cmp_key(key) != Ordering::Greater
	}

	pub fn min(self, other: Self) -> Self {
		if self <= other {
			self
		} else {
			other
		}
	}
}

impl<K: Ord> PartialOrd for Edge<K> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl<K: Ord> Ord for Edge<K> {
	fn cmp(&self, other: &Self) -> Ordering {
		match (self, other) {
			(Edge::Bottom, Edge::Bottom) => Ordering::Equal,
			(Edge::Bottom, _) => Ordering::Less,
			(_, Edge::Bottom) => Ordering::Greater,
			(Edge::Top, Edge::Top) => Ordering::Equal,
			(Edge::Top, _) => Ordering::Greater,
			(_, Edge::Top) => Ordering::Less,
			(Edge::Key(left), Edge::Key(right)) => left.cmp(right),
			(Edge::AfterKey(left), Edge::AfterKey(right)) => left.cmp(right),
			(Edge::Key(left), Edge::AfterKey(right)) => left.cmp(right).then(Ordering::Less),
			(Edge::AfterKey(left), Edge::Key(right)) => left.cmp(right).then(Ordering::Greater),
		}
	}
}

pub type OpaqueKey = EncodedKey;

impl BoundedKey for () {
	fn low() -> Self {}
}

impl DenseKey for () {
	fn successor(&self) -> Option<Self> {
		None
	}
}

impl BoundedKey for EncodedKey {
	fn low() -> Self {
		EncodedKey::new([])
	}
}

impl DenseKey for EncodedKey {
	fn successor(&self) -> Option<Self> {
		let mut bytes = Vec::with_capacity(self.as_slice().len() + 1);
		bytes.extend_from_slice(self.as_slice());
		bytes.push(0);
		Some(EncodedKey::new(bytes))
	}
}

#[cfg(test)]
mod tests;
