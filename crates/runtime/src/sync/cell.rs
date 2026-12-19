// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_loom))]
type UnsafeCellInner<T> = std::cell::UnsafeCell<T>;

#[cfg(reifydb_loom)]
type UnsafeCellInner<T> = loom::cell::UnsafeCell<T>;

pub struct UnsafeCell<T> {
	inner: UnsafeCellInner<T>,
}

impl<T> UnsafeCell<T> {
	pub fn new(value: T) -> Self {
		Self {
			inner: UnsafeCellInner::new(value),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
		f(self.inner.get())
	}

	#[cfg(reifydb_loom)]
	pub fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
		self.inner.with_mut(f)
	}

	pub fn into_inner(self) -> T {
		self.inner.into_inner()
	}
}
