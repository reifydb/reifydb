// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};

use crate::cache::CatalogCache;

impl CatalogCache {
	pub fn find_test(&self, test: TestId) -> Option<Test> {
		self.tests.get(&test).map(|entry| entry.value().clone())
	}

	pub fn find_test_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Test> {
		self.tests_by_name.get(&(namespace, name.to_string())).and_then(|entry| self.find_test(*entry.value()))
	}

	pub fn list_tests_in_namespace(&self, namespace: NamespaceId) -> Vec<Test> {
		self.tests
			.iter()
			.filter(|entry| entry.value().namespace == namespace)
			.map(|entry| entry.value().clone())
			.collect()
	}

	pub fn list_all_tests(&self) -> Vec<Test> {
		self.tests.iter().map(|entry| entry.value().clone()).collect()
	}

	pub fn set_test(&self, id: TestId, test: Option<Test>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.tests.get(&id) {
			let pre = entry.value();
			self.tests_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		match test {
			Some(new) => {
				self.tests_by_name.insert((new.namespace, new.name.clone()), id);
				self.tests.insert(id, new);
			}
			None => {
				self.tests.remove(&id);
			}
		}
	}
}
