// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::policy::PolicyCatalog;
use reifydb_model::interface::catalog::policy::{Policy, PolicyId, PolicyOperation, PolicyToCreate};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl PolicyCatalog for CatalogImpl {
	fn find_policy_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Policy>, ValueError> {
		CatalogImpl::find_policy_by_name(self, txn, name)
	}

	fn create_policy(
		&self,
		txn: &mut AdminTransaction,
		to_create: PolicyToCreate,
	) -> Result<(Policy, Vec<PolicyOperation>), ValueError> {
		CatalogImpl::create_policy(self, txn, to_create)
	}

	fn alter_policy(
		&self,
		txn: &mut AdminTransaction,
		policy_id: PolicyId,
		enabled: bool,
	) -> Result<(), ValueError> {
		CatalogImpl::alter_policy(self, txn, policy_id, enabled)
	}

	fn drop_policy(&self, txn: &mut AdminTransaction, policy_id: PolicyId) -> Result<(), ValueError> {
		CatalogImpl::drop_policy(self, txn, policy_id)
	}

	fn list_all_policies(&self, txn: &mut Transaction<'_>) -> Result<Vec<Policy>, ValueError> {
		CatalogImpl::list_all_policies(self, txn)
	}

	fn list_policy_operations(
		&self,
		txn: &mut Transaction<'_>,
		policy_id: PolicyId,
	) -> Result<Vec<PolicyOperation>, ValueError> {
		CatalogImpl::list_policy_operations(self, txn, policy_id)
	}
}
