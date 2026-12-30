// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::policy::{Policy, PolicyId, PolicyOperation, PolicyToCreate};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

pub trait PolicyCatalog {
	fn find_policy_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Policy>, ValueError>;

	fn create_policy(
		&self,
		txn: &mut AdminTransaction,
		to_create: PolicyToCreate,
	) -> Result<(Policy, Vec<PolicyOperation>), ValueError>;

	fn alter_policy(
		&self,
		txn: &mut AdminTransaction,
		policy_id: PolicyId,
		enabled: bool,
	) -> Result<(), ValueError>;

	fn drop_policy(&self, txn: &mut AdminTransaction, policy_id: PolicyId) -> Result<(), ValueError>;

	fn list_all_policies(&self, txn: &mut Transaction<'_>) -> Result<Vec<Policy>, ValueError>;

	fn list_policy_operations(
		&self,
		txn: &mut Transaction<'_>,
		policy_id: PolicyId,
	) -> Result<Vec<PolicyOperation>, ValueError>;
}
