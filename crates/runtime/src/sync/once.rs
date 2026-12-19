// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_loom))]
type OnceLockInner<T> = std::sync::OnceLock<T>;

#[cfg(reifydb_loom)]
type OnceLockInner<T> = loom::sync::Mutex<Option<T>>;

pub struct OnceLock<T> {
	inner: OnceLockInner<T>,
}

impl<T: Clone> Default for OnceLock<T> {
	fn default() -> Self {
		Self::new()
	}
}

impl<T: Clone> OnceLock<T> {
	#[cfg(not(reifydb_loom))]
	pub fn new() -> Self {
		Self {
			inner: OnceLockInner::new(),
		}
	}

	#[cfg(reifydb_loom)]
	pub fn new() -> Self {
		Self {
			inner: OnceLockInner::new(None),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub fn set(&self, value: T) {
		let _ = self.inner.set(value);
	}

	#[cfg(reifydb_loom)]
	pub fn set(&self, value: T) {
		let mut slot = self.inner.lock().expect("loom once lock poisoned");
		if slot.is_none() {
			*slot = Some(value);
		}
	}

	#[cfg(not(reifydb_loom))]
	pub fn get(&self) -> Option<T> {
		self.inner.get().cloned()
	}

	#[cfg(reifydb_loom)]
	pub fn get(&self) -> Option<T> {
		self.inner.lock().expect("loom once lock poisoned").clone()
	}
}
