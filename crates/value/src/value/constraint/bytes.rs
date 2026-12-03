// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Display, Formatter};

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(transparent)]
pub struct FieldBytes(u32);

impl FieldBytes {
	pub const fn new(bytes: u32) -> Self {
		Self(bytes)
	}

	pub const fn bytes(self) -> u32 {
		self.0
	}

	pub const MAX: Self = Self(u32::MAX);

	pub const MIN: Self = Self(0);
}

impl Display for FieldBytes {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		self.0.fmt(f)
	}
}

impl From<FieldBytes> for u32 {
	fn from(bytes_max: FieldBytes) -> Self {
		bytes_max.0
	}
}

impl From<u32> for FieldBytes {
	fn from(value: u32) -> Self {
		Self::new(value)
	}
}

impl From<FieldBytes> for usize {
	fn from(bytes_max: FieldBytes) -> Self {
		bytes_max.0 as usize
	}
}

impl From<usize> for FieldBytes {
	fn from(value: usize) -> Self {
		Self::new(value as u32)
	}
}
