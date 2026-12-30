// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::test::{TestCatalog, TestToCreate};
use reifydb_model::interface::catalog::{
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl TestCatalog for CatalogImpl {
	fn find_test(&self, txn: &mut Transaction<'_>, id: TestId) -> Result<Option<Test>, ValueError> {
		CatalogImpl::find_test(self, txn, id)
	}

	fn find_test_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Test>, ValueError> {
		CatalogImpl::find_test_by_name(self, txn, namespace, name)
	}

	fn list_tests_in_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Test>, ValueError> {
		CatalogImpl::list_tests_in_namespace(self, txn, namespace)
	}

	fn list_all_tests(&self, txn: &mut Transaction<'_>) -> Result<Vec<Test>, ValueError> {
		CatalogImpl::list_all_tests(self, txn)
	}

	fn drop_test(&self, txn: &mut AdminTransaction, id: TestId) -> Result<(), ValueError> {
		CatalogImpl::drop_test(self, txn, id)
	}

	fn create_test(&self, txn: &mut AdminTransaction, to_create: TestToCreate) -> Result<Test, ValueError> {
		CatalogImpl::create_test(self, txn, to_create)
	}
}
