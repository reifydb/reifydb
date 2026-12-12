// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{params::Params, value::identity::IdentityId};

#[test]
fn create_and_drop_in_same_txn_reflects_both() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	t.admin("CREATE USER idl_keep_a");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	txn.rql("CREATE USER idl_new_a", Params::None);
	txn.rql("DROP USER idl_keep_a", Params::None);

	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn), "idl_new_a").unwrap().is_some());
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn), "idl_keep_a").unwrap().is_none());
}

#[test]
fn rolled_back_create_and_drop_leave_committed_state_intact() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	t.admin("CREATE USER idl_keep_b");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	txn.rql("CREATE USER idl_new_b", Params::None);
	txn.rql("DROP USER idl_keep_b", Params::None);
	txn.rollback().unwrap();

	let mut txn2 = t.begin_admin(IdentityId::system()).unwrap();
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn2), "idl_new_b").unwrap().is_none());
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn2), "idl_keep_b").unwrap().is_some());
}

#[test]
fn committed_create_and_drop_are_reflected_in_new_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	t.admin("CREATE USER idl_keep_c");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	txn.rql("CREATE USER idl_new_c", Params::None);
	txn.rql("DROP USER idl_keep_c", Params::None);
	txn.commit().unwrap();

	let mut txn2 = t.begin_admin(IdentityId::system()).unwrap();
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn2), "idl_new_c").unwrap().is_some());
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn2), "idl_keep_c").unwrap().is_none());
}

#[test]
fn concurrent_txn_sees_only_committed_state() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	t.admin("CREATE USER idl_keep_d");

	let mut txn1 = t.begin_admin(IdentityId::system()).unwrap();
	txn1.rql("CREATE USER idl_new_d", Params::None);
	txn1.rql("DROP USER idl_keep_d", Params::None);

	let mut txn2 = t.begin_admin(IdentityId::system()).unwrap();
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn2), "idl_new_d").unwrap().is_none());
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn2), "idl_keep_d").unwrap().is_some());

	txn1.commit().unwrap();
	drop(txn2);

	let mut txn3 = t.begin_admin(IdentityId::system()).unwrap();
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn3), "idl_new_d").unwrap().is_some());
	assert!(catalog.find_identity_by_name(&mut Transaction::Admin(&mut txn3), "idl_keep_d").unwrap().is_none());
}
