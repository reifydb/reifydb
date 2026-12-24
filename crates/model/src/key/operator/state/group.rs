// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Display, Formatter};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::util::hash::{Hash128, xxh3_128};
use serde::{Deserialize, Serialize};

use crate::metrics::heap::HeapSize;

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GroupId([u8; GroupId::WIDTH]);

impl GroupId {
	pub const WIDTH: usize = 24;

	const HASH_OFFSET: usize = size_of::<u64>();

	const NOT_A_WINDOW: u64 = u64::MAX;

	pub const ROOT: Self = Self([0; Self::WIDTH]);

	pub const FIRST_NON_ROOT: Self = {
		let mut bytes = [0u8; Self::WIDTH];
		bytes[Self::WIDTH - 1] = 1;
		Self(bytes)
	};

	pub const UNKEYED: Self = {
		let mut bytes = [0u8; Self::WIDTH];
		let mut idx = 0;
		while idx < Self::HASH_OFFSET {
			bytes[idx] = u8::MAX;
			idx += 1;
		}
		Self(bytes)
	};

	pub const MIN: Self = Self([u8::MIN; Self::WIDTH]);

	pub const MAX: Self = Self([u8::MAX; Self::WIDTH]);

	pub const fn from_bytes(bytes: [u8; Self::WIDTH]) -> Self {
		Self(bytes)
	}

	pub const fn as_bytes(&self) -> &[u8; Self::WIDTH] {
		&self.0
	}

	pub fn of(key: &EncodedKey) -> Self {
		Self::hashed(xxh3_128(key.as_slice()))
	}

	pub fn hashed(hash: Hash128) -> Self {
		match hash.0 {
			0 => Self::FIRST_NON_ROOT,
			carried => Self::at(Self::NOT_A_WINDOW, carried),
		}
	}

	pub fn window(partition: Hash128, window_id: u64) -> Self {
		assert!(
			window_id != Self::NOT_A_WINDOW,
			"window id {window_id} is the sentinel that marks a group as having no window; a window \
			 minted at it would collide with the join and distinct groups of the same operator"
		);
		Self::at(window_id, partition.0)
	}

	pub fn window_span(window_id: u64) -> (Self, Self) {
		(Self::at(window_id, u128::MIN), Self::at(window_id, u128::MAX))
	}

	pub fn window_id(&self) -> Option<u64> {
		let mut leading = [0u8; size_of::<u64>()];
		leading.copy_from_slice(&self.0[..Self::HASH_OFFSET]);
		match !u64::from_be_bytes(leading) {
			Self::NOT_A_WINDOW => None,
			window_id => Some(window_id),
		}
	}

	pub fn partition(&self) -> Hash128 {
		let mut hash = [0u8; size_of::<u128>()];
		hash.copy_from_slice(&self.0[Self::HASH_OFFSET..]);
		Hash128(u128::from_be_bytes(hash))
	}

	fn at(window_id: u64, hash: u128) -> Self {
		let mut bytes = [0u8; Self::WIDTH];
		bytes[..Self::HASH_OFFSET].copy_from_slice(&(!window_id).to_be_bytes());
		bytes[Self::HASH_OFFSET..].copy_from_slice(&hash.to_be_bytes());
		Self(bytes)
	}

	pub fn is_root(&self) -> bool {
		*self == Self::ROOT
	}

	pub fn successor(&self) -> Option<Self> {
		let mut bytes = self.0;
		for byte in bytes.iter_mut().rev() {
			let (stepped, carried) = byte.overflowing_add(1);
			*byte = stepped;
			if !carried {
				return Some(Self(bytes));
			}
		}
		None
	}

	pub fn predecessor(&self) -> Option<Self> {
		let mut bytes = self.0;
		for byte in bytes.iter_mut().rev() {
			let (stepped, borrowed) = byte.overflowing_sub(1);
			*byte = stepped;
			if !borrowed {
				return Some(Self(bytes));
			}
		}
		None
	}
}

impl Display for GroupId {
	fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), fmt::Error> {
		for byte in self.0 {
			write!(f, "{byte:02x}")?;
		}
		Ok(())
	}
}

impl HeapSize for GroupId {
	fn heap_size(&self) -> usize {
		0
	}
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupSet(Vec<GroupId>);

impl GroupSet {
	pub fn new(groups: impl IntoIterator<Item = GroupId>) -> Self {
		let mut groups: Vec<GroupId> = groups.into_iter().filter(|g| !g.is_root()).collect();
		groups.sort_unstable();
		groups.dedup();
		Self(groups)
	}

	pub fn contains(&self, group: GroupId) -> bool {
		self.0.binary_search(&group).is_ok()
	}

	pub fn as_slice(&self) -> &[GroupId] {
		&self.0
	}

	pub fn len(&self) -> usize {
		self.0.len()
	}

	pub fn is_empty(&self) -> bool {
		self.0.is_empty()
	}
}
