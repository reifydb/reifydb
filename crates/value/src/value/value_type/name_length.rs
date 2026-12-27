// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{error::TypeError, fragment::Fragment};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TypeNameLength(usize);

impl TypeNameLength {
	pub const MAX: Self = Self(1024);

	pub const fn bytes(self) -> usize {
		self.0
	}

	pub fn of(name: &str) -> Self {
		Self(name.len())
	}

	pub fn check(name: &str, fragment: &Fragment) -> Result<(), TypeError> {
		match Self::of(name) <= Self::MAX {
			true => Ok(()),
			false => Err(TypeError::TypeNameTooLong {
				max: Self::MAX,
				fragment: fragment.clone(),
			}),
		}
	}
}
