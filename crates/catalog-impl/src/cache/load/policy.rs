// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_model::key::identity::{PolicyKey, PolicyOpKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::store::policy::{convert_policy, convert_policy_op};

pub(crate) fn load_policies(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = PolicyKey::full_scan();
	let mut stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream.by_ref() {
		let multi = entry?;
		let version = multi.version;
		let policy = convert_policy(multi)?;
		catalog.set_policy(policy.id, version, Some(policy));
	}
	drop(stream);

	let op_range = PolicyOpKey::full_scan();
	let op_stream = rx.range(op_range, RangeScope::All, 1024)?;

	let mut operations: HashMap<_, Vec<_>> = HashMap::new();
	for entry in op_stream {
		let multi = entry?;
		let op_def = convert_policy_op(multi)?;
		operations.entry(op_def.policy_id).or_default().push(op_def);
	}

	for (policy_id, ops) in operations {
		catalog.set_policy_operations(policy_id, ops);
	}

	Ok(())
}
