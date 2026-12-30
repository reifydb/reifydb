// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, sync::Arc};

use crossbeam_skiplist::SkipMap;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::sync::rwlock::RwLock;

#[derive(Debug)]
pub struct MultiVersionContainer<T: Debug + Clone + Send + Sync + 'static> {
	inner: Arc<RwLock<MultiVersionDefInner<T>>>,
}

#[derive(Debug)]
struct MultiVersionDefInner<T: Debug + Clone + Send + Sync + 'static> {
	versions: SkipMap<CommitVersion, Option<T>>,
}

impl<T: Debug + Clone + Send + Sync + 'static> MultiVersionContainer<T> {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(RwLock::new(MultiVersionDefInner {
				versions: SkipMap::new(),
			})),
		}
	}

	pub fn insert(&self, version: impl Into<CommitVersion>, value: T) -> Option<Option<T>> {
		let version = version.into();
		let inner = self.inner.write();
		if let Some(entry) = inner.versions.get(&version) {
			let old_value = entry.value().clone();
			inner.versions.insert(version, Some(value));
			Some(old_value)
		} else {
			inner.versions.insert(version, Some(value));
			None
		}
	}

	pub fn get(&self, version: impl Into<CommitVersion>) -> Option<T> {
		let version = version.into();
		let inner = self.inner.read();

		inner.versions.range(..=version).next_back().and_then(|entry| entry.value().clone())
	}

	pub fn get_latest(&self) -> Option<T> {
		let inner = self.inner.read();
		inner.versions.back().and_then(|entry| entry.value().clone())
	}

	pub fn versions(&self) -> Vec<CommitVersion> {
		let inner = self.inner.read();
		inner.versions.iter().map(|entry| *entry.key()).collect()
	}

	pub fn remove(&self, version: impl Into<CommitVersion>) -> Option<Option<T>> {
		let version = version.into();
		let inner = self.inner.write();

		if let Some(entry) = inner.versions.get(&version) {
			let old_value = entry.value().clone();
			inner.versions.insert(version, None);
			Some(old_value)
		} else {
			inner.versions.insert(version, None);
			None
		}
	}

	pub fn trim(&self, cutoff: CommitVersion) -> usize {
		let inner = self.inner.write();
		let Some(visible) = inner.versions.range(..=cutoff).next_back() else {
			return 0;
		};
		let mut unneeded: Vec<CommitVersion> =
			inner.versions.range(..*visible.key()).map(|entry| *entry.key()).collect();
		if visible.value().is_none() {
			unneeded.push(*visible.key());
		}
		for version in &unneeded {
			inner.versions.remove(version);
		}
		unneeded.len()
	}

	pub fn len(&self) -> usize {
		let inner = self.inner.read();
		inner.versions.len()
	}

	pub fn is_empty(&self) -> bool {
		let inner = self.inner.read();
		inner.versions.is_empty()
	}

	pub fn clear(&self) {
		let inner = self.inner.write();
		inner.versions.clear();
	}
}

impl<T: Debug + Clone + Send + Sync + 'static> Clone for MultiVersionContainer<T> {
	fn clone(&self) -> Self {
		Self {
			inner: Arc::clone(&self.inner),
		}
	}
}

impl<T: Debug + Clone + Send + Sync + 'static> Default for MultiVersionContainer<T> {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
pub mod tests;
