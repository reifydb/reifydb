// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use cfg_if::cfg_if;

#[cfg(not(reifydb_loom))]
pub(crate) mod host;
#[cfg(reifydb_loom)]
pub(crate) mod loom;

cfg_if! {
	if #[cfg(reifydb_loom)] {
		type LazyLockInnerImpl<T> = loom::LazyLockInner<T>;
	} else {
		type LazyLockInnerImpl<T> = host::LazyLockInner<T>;
	}
}

pub struct LazyLock<T: 'static> {
	inner: LazyLockInnerImpl<T>,
}

impl<T: 'static> LazyLock<T> {
	#[inline]
	pub const fn new(init: fn() -> T) -> Self {
		Self {
			inner: LazyLockInnerImpl::new(init),
		}
	}

	#[inline]
	pub fn get(&'static self) -> &'static T {
		self.inner.get()
	}
}
