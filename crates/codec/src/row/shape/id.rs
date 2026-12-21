// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use serde::{Deserialize, Serialize};

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowShapeId(pub u32);

impl RowShapeId {
	pub const ENCODED_SIZE: usize = size_of::<u32>();

	pub const MAX: RowShapeId = RowShapeId((1 << 30) - 1);

	#[inline]
	pub const fn to_le_bytes(self) -> [u8; Self::ENCODED_SIZE] {
		self.0.to_le_bytes()
	}

	#[inline]
	pub const fn from_le_bytes(bytes: [u8; Self::ENCODED_SIZE]) -> Self {
		Self(u32::from_le_bytes(bytes))
	}
}

impl fmt::Display for RowShapeId {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.0.fmt(f)
	}
}
