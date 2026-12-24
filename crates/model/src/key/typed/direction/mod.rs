// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, cmp::Ordering, fmt::Debug, hash::Hash};

mod scalar;

use crate::{
	key::typed::{
		BoundedKey, DenseKey,
		layout::{KeyColumnType, KeyValue},
	},
	metrics::heap::HeapSize,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
	Asc,
	Desc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Asc<T>(pub T);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Desc<T>(pub T);

impl<T: Ord> Ord for Asc<T> {
	fn cmp(&self, other: &Self) -> Ordering {
		self.0.cmp(&other.0)
	}
}

impl<T: Ord> PartialOrd for Asc<T> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl<T: Ord> Ord for Desc<T> {
	fn cmp(&self, other: &Self) -> Ordering {
		other.0.cmp(&self.0)
	}
}

impl<T: Ord> PartialOrd for Desc<T> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl<T: HeapSize> HeapSize for Asc<T> {
	fn heap_size(&self) -> usize {
		self.0.heap_size()
	}
}

impl<T: HeapSize> HeapSize for Desc<T> {
	fn heap_size(&self) -> usize {
		self.0.heap_size()
	}
}

pub trait KeyScalar: Clone + Ord + Hash + Debug + HeapSize + Send + Sync + 'static {
	const MIN: Self;
	const MAX: Self;
	const COLUMN_TYPE: KeyColumnType;

	fn successor(&self) -> Option<Self>;

	fn predecessor(&self) -> Option<Self>;

	fn to_key_value(&self) -> KeyValue;

	fn from_key_value(value: KeyValue) -> Option<Self>;
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyBytes(Cow<'static, [u8]>);

impl KeyBytes {
	const TOP: u8 = 0xff;

	pub fn new(bytes: Vec<u8>) -> Option<Self> {
		match bytes.first() {
			Some(&Self::TOP) => None,
			_ => Some(Self(Cow::Owned(bytes))),
		}
	}

	pub fn as_bytes(&self) -> &[u8] {
		&self.0
	}

	fn is_max(&self) -> bool {
		self.0.as_ref() == [Self::TOP]
	}
}

impl HeapSize for KeyBytes {
	fn heap_size(&self) -> usize {
		match &self.0 {
			Cow::Borrowed(_) => 0,
			Cow::Owned(bytes) => bytes.capacity(),
		}
	}
}

impl KeyScalar for KeyBytes {
	const MIN: Self = KeyBytes(Cow::Borrowed(&[]));
	const MAX: Self = KeyBytes(Cow::Borrowed(&[Self::TOP]));
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::Bytes;

	fn successor(&self) -> Option<Self> {
		if self.is_max() {
			return None;
		}
		let mut out = self.0.to_vec();
		out.push(0x00);
		Some(Self(Cow::Owned(out)))
	}

	fn predecessor(&self) -> Option<Self> {
		None
	}

	fn to_key_value(&self) -> KeyValue {
		KeyValue::Bytes(self.0.to_vec())
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::Bytes(v) if v.as_slice() == [Self::TOP] => Some(Self::MAX),
			KeyValue::Bytes(v) => Self::new(v),
			_ => None,
		}
	}
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TailBytes(Cow<'static, [u8]>);

impl TailBytes {
	pub fn new(bytes: Vec<u8>) -> Self {
		Self(Cow::Owned(bytes))
	}

	pub fn as_bytes(&self) -> &[u8] {
		&self.0
	}
}

impl HeapSize for TailBytes {
	fn heap_size(&self) -> usize {
		match &self.0 {
			Cow::Borrowed(_) => 0,
			Cow::Owned(bytes) => bytes.capacity(),
		}
	}
}

impl KeyScalar for TailBytes {
	const MIN: Self = TailBytes(Cow::Borrowed(&[]));
	const MAX: Self = TailBytes(Cow::Borrowed(&[0xff]));
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::Tail;

	fn successor(&self) -> Option<Self> {
		let mut out = self.0.to_vec();
		out.push(0x00);
		Some(Self(Cow::Owned(out)))
	}

	fn predecessor(&self) -> Option<Self> {
		None
	}

	fn to_key_value(&self) -> KeyValue {
		KeyValue::Tail(self.0.to_vec())
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::Tail(v) => Some(Self::new(v)),
			_ => None,
		}
	}
}

impl<T: KeyScalar> BoundedKey for Asc<T> {
	fn low() -> Self {
		Asc(T::MIN)
	}
}

impl<T: KeyScalar> DenseKey for Asc<T> {
	fn successor(&self) -> Option<Self> {
		self.0.successor().map(Asc)
	}
}

impl<T: KeyScalar> BoundedKey for Desc<T> {
	fn low() -> Self {
		Desc(T::MAX)
	}
}

impl<T: KeyScalar> DenseKey for Desc<T> {
	fn successor(&self) -> Option<Self> {
		self.0.predecessor().map(Desc)
	}
}

mod internal {
	pub trait Internal {}
}

pub trait KeyField: internal::Internal {
	const DIRECTION: Direction;

	fn to_key_value(&self) -> KeyValue;

	fn from_key_value(value: KeyValue) -> Option<Self>
	where
		Self: Sized;
}

impl<T> internal::Internal for Asc<T> {}

impl<T> internal::Internal for Desc<T> {}

impl<T: KeyScalar> KeyField for Asc<T> {
	const DIRECTION: Direction = Direction::Asc;

	fn to_key_value(&self) -> KeyValue {
		self.0.to_key_value()
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		T::from_key_value(value).map(Asc)
	}
}

impl<T: KeyScalar> KeyField for Desc<T> {
	const DIRECTION: Direction = Direction::Desc;

	fn to_key_value(&self) -> KeyValue {
		self.0.to_key_value()
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		T::from_key_value(value).map(Desc)
	}
}

#[cfg(test)]
mod tests;
