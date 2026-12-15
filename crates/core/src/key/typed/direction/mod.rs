// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, fmt::Debug, hash::Hash};

use reifydb_codec::row::shape::fingerprint::RowShapeFingerprint;
use reifydb_value::{
	util::hash::{Hash64, Hash128},
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	key::{
		operator::state::group::GroupId,
		typed::{
			BoundedKey, DenseKey,
			layout::{KeyColumnType, KeyValue},
		},
	},
	metrics::heap::HeapSize,
	state::{join::ContentVersion, timer::TimerKind},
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

impl KeyScalar for u8 {
	const MIN: Self = u8::MIN;
	const MAX: Self = u8::MAX;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U8;

	fn successor(&self) -> Option<Self> {
		self.checked_add(1)
	}

	fn predecessor(&self) -> Option<Self> {
		self.checked_sub(1)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U8(*self)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U8(v) => Some(v),
			_ => None,
		}
	}
}

impl KeyScalar for i64 {
	const MIN: Self = i64::MIN;
	const MAX: Self = i64::MAX;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U64;

	fn successor(&self) -> Option<Self> {
		((*self as u64) ^ (1u64 << 63)).checked_add(1).map(|order| (order ^ (1u64 << 63)) as i64)
	}

	fn predecessor(&self) -> Option<Self> {
		((*self as u64) ^ (1u64 << 63)).checked_sub(1).map(|order| (order ^ (1u64 << 63)) as i64)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U64((*self as u64) ^ (1u64 << 63))
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U64(v) => Some((v ^ (1u64 << 63)) as i64),
			_ => None,
		}
	}
}

impl KeyScalar for u64 {
	const MIN: Self = u64::MIN;
	const MAX: Self = u64::MAX;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U64;

	fn successor(&self) -> Option<Self> {
		self.checked_add(1)
	}

	fn predecessor(&self) -> Option<Self> {
		self.checked_sub(1)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U64(*self)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U64(v) => Some(v),
			_ => None,
		}
	}
}

impl KeyScalar for [u8; 16] {
	const MIN: Self = [0x00; 16];
	const MAX: Self = [0xff; 16];
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::Blob16;

	fn successor(&self) -> Option<Self> {
		let mut out = *self;
		for byte in out.iter_mut().rev() {
			match byte.checked_add(1) {
				Some(next) => {
					*byte = next;
					return Some(out);
				}
				None => *byte = 0x00,
			}
		}
		None
	}

	fn predecessor(&self) -> Option<Self> {
		let mut out = *self;
		for byte in out.iter_mut().rev() {
			match byte.checked_sub(1) {
				Some(previous) => {
					*byte = previous;
					return Some(out);
				}
				None => *byte = 0xff,
			}
		}
		None
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::Blob16(*self)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::Blob16(v) => Some(v),
			_ => None,
		}
	}
}

impl KeyScalar for GroupId {
	const MIN: Self = GroupId::MIN;
	const MAX: Self = GroupId::MAX;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::Blob24;

	fn successor(&self) -> Option<Self> {
		GroupId::successor(self)
	}

	fn predecessor(&self) -> Option<Self> {
		GroupId::predecessor(self)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::Blob24(*self.as_bytes())
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::Blob24(v) => Some(GroupId::from_bytes(v)),
			_ => None,
		}
	}
}

impl KeyScalar for RowNumber {
	const MIN: Self = RowNumber(u64::MIN);
	const MAX: Self = RowNumber(u64::MAX);
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U64;

	fn successor(&self) -> Option<Self> {
		self.0.checked_add(1).map(RowNumber)
	}

	fn predecessor(&self) -> Option<Self> {
		self.0.checked_sub(1).map(RowNumber)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U64(self.0)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U64(v) => Some(RowNumber(v)),
			_ => None,
		}
	}
}

impl KeyScalar for ContentVersion {
	const MIN: Self = ContentVersion(u64::MIN);
	const MAX: Self = ContentVersion(u64::MAX);
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U64;

	fn successor(&self) -> Option<Self> {
		self.0.checked_add(1).map(ContentVersion)
	}

	fn predecessor(&self) -> Option<Self> {
		self.0.checked_sub(1).map(ContentVersion)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U64(self.0)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U64(v) => Some(ContentVersion(v)),
			_ => None,
		}
	}
}

impl KeyScalar for RowShapeFingerprint {
	const MIN: Self = RowShapeFingerprint(Hash64(u64::MIN));
	const MAX: Self = RowShapeFingerprint(Hash64(u64::MAX));
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U64;

	fn successor(&self) -> Option<Self> {
		self.0.0.checked_add(1).map(|next| RowShapeFingerprint(Hash64(next)))
	}

	fn predecessor(&self) -> Option<Self> {
		self.0.0.checked_sub(1).map(|previous| RowShapeFingerprint(Hash64(previous)))
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U64(self.0.0)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U64(v) => Some(RowShapeFingerprint(Hash64(v))),
			_ => None,
		}
	}
}

impl KeyScalar for Hash128 {
	const MIN: Self = Hash128(u128::MIN);
	const MAX: Self = Hash128(u128::MAX);
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::Blob16;

	fn successor(&self) -> Option<Self> {
		self.0.checked_add(1).map(Hash128)
	}

	fn predecessor(&self) -> Option<Self> {
		self.0.checked_sub(1).map(Hash128)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::Blob16(self.0.to_be_bytes())
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::Blob16(v) => Some(Hash128(u128::from_be_bytes(v))),
			_ => None,
		}
	}
}

impl KeyScalar for Partition {
	const MIN: Self = Partition::EMPTY;
	const MAX: Self = Partition::PAST_EVERY_ENCODING;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::Bytes;

	fn successor(&self) -> Option<Self> {
		if *self >= Self::MAX {
			return None;
		}
		let mut bytes = Vec::with_capacity(self.as_bytes().len() + 1);
		bytes.extend_from_slice(self.as_bytes());
		bytes.push(0x00);
		Some(Partition::from_encoded(&bytes))
	}

	fn predecessor(&self) -> Option<Self> {
		panic!("an encoded partition has no predecessor: a partition key column must be ascending")
	}

	fn to_key_value(&self) -> KeyValue {
		KeyValue::Bytes(self.as_bytes().to_vec())
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::Bytes(v) => Some(Partition::from_encoded(&v)),
			_ => None,
		}
	}
}

impl KeyScalar for DateTime {
	const MIN: Self = DateTime::MIN;
	const MAX: Self = DateTime::MAX;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U64;

	fn successor(&self) -> Option<Self> {
		self.to_order().checked_add(1).map(DateTime::from_order)
	}

	fn predecessor(&self) -> Option<Self> {
		self.to_order().checked_sub(1).map(DateTime::from_order)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U64(self.to_order())
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U64(v) => Some(DateTime::from_order(v)),
			_ => None,
		}
	}
}

impl KeyScalar for TimerKind {
	const MIN: Self = TimerKind::Seal;
	const MAX: Self = TimerKind::ForgetPass;
	const COLUMN_TYPE: KeyColumnType = KeyColumnType::U8;

	fn successor(&self) -> Option<Self> {
		TimerKind::from_u8(*self as u8 + 1)
	}

	fn predecessor(&self) -> Option<Self> {
		(*self as u8).checked_sub(1).and_then(TimerKind::from_u8)
	}
	fn to_key_value(&self) -> KeyValue {
		KeyValue::U8(*self as u8)
	}

	fn from_key_value(value: KeyValue) -> Option<Self> {
		match value {
			KeyValue::U8(v) => TimerKind::from_u8(v),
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
