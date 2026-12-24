// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackTestChangeOperations,
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};
use reifydb_transaction::{
	change::TransactionalTestChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	CatalogStore,
	catalog::{Catalog, name::QualifiedName},
	error::kind::NameKind,
	store::test::create::TestToCreate as StoreTestToCreate,
};

#[derive(Debug, Clone)]
pub struct TestToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub cases: Option<String>,
	pub body: String,
}

impl TestToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

impl From<TestToCreate> for StoreTestToCreate {
	fn from(to_create: TestToCreate) -> Self {
		StoreTestToCreate {
			name: to_create.name,
			namespace: to_create.namespace,
			cases: to_create.cases,
			body: to_create.body,
		}
	}
}

impl Catalog {
	#[instrument(name = "catalog::test::find", level = "trace", skip(self, txn))]
	pub fn find_test(&self, txn: &mut Transaction<'_>, id: TestId) -> Result<Option<Test>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(_) | Transaction::Query(_) => Ok(self.cache.find_test(id)),
			Transaction::Admin(admin) => {
				if let Some(test) = TransactionalTestChanges::find_test(admin, id) {
					return Ok(Some(test.clone()));
				}
				if TransactionalTestChanges::is_test_deleted(admin, id) {
					return Ok(None);
				}
				if let Some(test) = self.cache.find_test(id) {
					return Ok(Some(test));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(t) = TransactionalTestChanges::find_test(t.inner, id) {
					return Ok(Some(t.clone()));
				}
				if TransactionalTestChanges::is_test_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(t) = self.cache.find_test(id) {
					return Ok(Some(t));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::test::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_test_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Test>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(_) | Transaction::Query(_) => {
				Ok(self.cache.find_test_by_name(namespace, name))
			}
			Transaction::Admin(admin) => {
				if let Some(test) = TransactionalTestChanges::find_test_by_name(admin, namespace, name)
				{
					return Ok(Some(test.clone()));
				}
				if TransactionalTestChanges::is_test_deleted_by_name(admin, namespace, name) {
					return Ok(None);
				}
				if let Some(test) = self.cache.find_test_by_name(namespace, name) {
					return Ok(Some(test));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(t) = TransactionalTestChanges::find_test_by_name(t.inner, namespace, name) {
					return Ok(Some(t.clone()));
				}
				if TransactionalTestChanges::is_test_deleted_by_name(t.inner, namespace, name) {
					return Ok(None);
				}
				if let Some(t) = self.cache.find_test_by_name(namespace, name) {
					return Ok(Some(t));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::test::list_in_namespace", level = "trace", skip(self, txn))]
	pub fn list_tests_in_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Test>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(_) | Transaction::Query(_) => {
				Ok(self.cache.list_tests_in_namespace(namespace))
			}
			Transaction::Admin(admin) => {
				let mut tests = self.cache.list_tests_in_namespace(namespace);

				for change in &admin.changes.test {
					if let Some(t) = &change.post
						&& t.namespace == namespace && !tests
						.iter()
						.any(|existing| existing.id == t.id)
					{
						tests.push(t.clone());
					}
				}

				tests.retain(|t| !admin.is_test_deleted(t.id));
				Ok(tests)
			}
			Transaction::Test(t) => {
				let mut tests = self.cache.list_tests_in_namespace(namespace);

				for change in &t.inner.changes.test {
					if let Some(tst) = &change.post
						&& tst.namespace == namespace && !tests
						.iter()
						.any(|existing| existing.id == tst.id)
					{
						tests.push(tst.clone());
					}
				}

				tests.retain(|tst| !t.inner.is_test_deleted(tst.id));
				Ok(tests)
			}
		}
	}

	#[instrument(name = "catalog::test::list_all", level = "trace", skip(self, txn))]
	pub fn list_all_tests(&self, txn: &mut Transaction<'_>) -> Result<Vec<Test>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(_) | Transaction::Query(_) => Ok(self.cache.list_all_tests()),
			Transaction::Admin(admin) => {
				let mut tests = self.cache.list_all_tests();
				for change in &admin.changes.test {
					if let Some(t) = &change.post
						&& !tests.iter().any(|existing| existing.id == t.id)
					{
						tests.push(t.clone());
					}
				}

				tests.retain(|t| !admin.is_test_deleted(t.id));
				Ok(tests)
			}
			Transaction::Test(t) => {
				let mut tests = self.cache.list_all_tests();
				for change in &t.inner.changes.test {
					if let Some(tst) = &change.post
						&& !tests.iter().any(|existing| existing.id == tst.id)
					{
						tests.push(tst.clone());
					}
				}

				tests.retain(|tst| !t.inner.is_test_deleted(tst.id));
				Ok(tests)
			}
		}
	}

	#[instrument(name = "catalog::test::drop", level = "info", skip(self, txn))]
	pub fn drop_test(&self, txn: &mut AdminTransaction, id: TestId) -> Result<(), ValueError> {
		if let Some(test) = self.find_test(&mut Transaction::Admin(&mut *txn), id)? {
			CatalogStore::drop_test(txn, &test)?;
			txn.track_test_deleted(test)?;
		}
		Ok(())
	}

	#[instrument(name = "catalog::test::create", level = "info", skip(self, txn, to_create))]
	pub fn create_test(&self, txn: &mut AdminTransaction, to_create: TestToCreate) -> Result<Test, ValueError> {
		self.reject_name_taken(&mut Transaction::Admin(&mut *txn), to_create.qualified(), NameKind::Test)?;
		let test = CatalogStore::create_test(txn, to_create.into())?;
		txn.track_test_created(test.clone())?;

		Ok(test)
	}
}
