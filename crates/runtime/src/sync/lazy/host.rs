// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

pub struct LazyLockInner<T> {
	inner: LazyLock<T, fn() -> T>,
}

impl<T> LazyLockInner<T> {
	pub const fn new(init: fn() -> T) -> Self {
		Self {
			inner: LazyLock::new(init),
		}
	}

	pub fn get(&'static self) -> &'static T {
		LazyLock::force(&self.inner)
	}
}
