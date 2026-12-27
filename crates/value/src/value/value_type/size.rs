// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{error::TypeError, fragment::Fragment};

const MEMBER_BYTES: usize = 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TypeSize(usize);

impl TypeSize {
	pub const MAX: Self = Self(64 * 1024);

	pub const fn bytes(self) -> usize {
		self.0
	}

	pub fn of_fields<'a>(names: impl IntoIterator<Item = &'a str>) -> Self {
		Self(names.into_iter().map(|name| name.len() + MEMBER_BYTES).sum())
	}

	pub const fn of_elements(count: usize) -> Self {
		Self(count.saturating_mul(MEMBER_BYTES))
	}

	pub fn check(self, fragment: &Fragment) -> Result<(), TypeError> {
		match self <= Self::MAX {
			true => Ok(()),
			false => Err(TypeError::TypeTooLarge {
				max: Self::MAX,
				fragment: fragment.clone(),
			}),
		}
	}
}
