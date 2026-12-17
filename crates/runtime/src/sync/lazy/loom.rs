// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use loom::lazy_static::Lazy;

pub struct LazyLockInner<T> {
	inner: Lazy<T>,
}

impl<T: 'static> LazyLockInner<T> {
	pub const fn new(init: fn() -> T) -> Self {
		Self {
			inner: Lazy {
				init,
				_p: PhantomData,
			},
		}
	}

	pub fn get(&'static self) -> &'static T {
		self.inner.get()
	}
}
