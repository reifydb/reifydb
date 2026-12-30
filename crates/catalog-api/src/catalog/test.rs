// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::name::QualifiedName;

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

pub trait TestCatalog {
	fn find_test(&self, txn: &mut Transaction<'_>, id: TestId) -> Result<Option<Test>, ValueError>;

	fn find_test_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Test>, ValueError>;

	fn list_tests_in_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Test>, ValueError>;

	fn list_all_tests(&self, txn: &mut Transaction<'_>) -> Result<Vec<Test>, ValueError>;

	fn drop_test(&self, txn: &mut AdminTransaction, id: TestId) -> Result<(), ValueError>;

	fn create_test(&self, txn: &mut AdminTransaction, to_create: TestToCreate) -> Result<Test, ValueError>;
}
