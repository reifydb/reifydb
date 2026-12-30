// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::policy::{Policy, PolicyTargetType};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::read::{is_from_op_with_body, policy_matches_scan};

#[derive(Debug)]
pub struct ReadPolicies {
	policies: Vec<Policy>,
}

impl ReadPolicies {
	pub fn load(catalog: &Catalog, tx: &mut Transaction<'_>) -> Result<Self, ValueError> {
		let mut policies = Vec::new();
		for policy in catalog.list_all_policies(tx)? {
			if catalog.list_policy_operations(tx, policy.id)?.iter().any(is_from_op_with_body) {
				policies.push(policy);
			}
		}
		Ok(Self {
			policies,
		})
	}

	pub fn opens(&self, target_type: PolicyTargetType, namespace: &str, object: &str) -> bool {
		self.policies.iter().any(|policy| policy_matches_scan(policy, target_type, namespace, object))
	}
}
