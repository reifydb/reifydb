// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::flow::FlowStatus;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use super::*;
use crate::test_utils::ensure_test_flow;

#[test]
fn test_poison_flow() {
	let mut txn = create_test_admin_transaction();
	let flow = ensure_test_flow(&mut txn);

	assert_eq!(flow.status, FlowStatus::Active);

	CatalogStore::poison_flow(&mut txn, flow.id, "v 13 refused".to_string()).unwrap();
	let updated = CatalogStore::get_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap();
	assert_eq!(
		updated.status,
		FlowStatus::Poisoned {
			reason: "v 13 refused".to_string()
		}
	);

	CatalogStore::poison_flow(&mut txn, flow.id, "upstream t::a is poisoned".to_string()).unwrap();
	let updated = CatalogStore::get_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap();
	assert_eq!(
		updated.status,
		FlowStatus::Poisoned {
			reason: "v 13 refused".to_string()
		}
	);
}
