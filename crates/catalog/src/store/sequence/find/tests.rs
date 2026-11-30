// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{
	CatalogStore,
	store::sequence::system::SystemSequence,
	system::ids::sequences::{NAMESPACE, SINK_CONNECTOR},
};

#[test]
fn the_reported_counter_is_the_one_the_generator_actually_issued() {
	let mut txn = create_test_admin_transaction();

	let issued = SystemSequence::next_namespace_id(&mut txn).unwrap();

	let found = CatalogStore::find_sequence(&mut Transaction::Admin(&mut txn), NAMESPACE).unwrap().unwrap();
	assert_eq!(found.value, issued.0);
}

#[test]
fn each_issue_advances_the_reported_counter_by_one() {
	let mut txn = create_test_admin_transaction();

	SystemSequence::next_namespace_id(&mut txn).unwrap();
	let before = CatalogStore::find_sequence(&mut Transaction::Admin(&mut txn), NAMESPACE).unwrap().unwrap().value;
	SystemSequence::next_namespace_id(&mut txn).unwrap();
	let after = CatalogStore::find_sequence(&mut Transaction::Admin(&mut txn), NAMESPACE).unwrap().unwrap().value;

	assert_eq!(after, before + 1);
}

#[test]
fn a_sequence_never_issued_from_reports_zero_rather_than_failing() {
	let mut txn = create_test_admin_transaction();

	let found = CatalogStore::find_sequence(&mut Transaction::Admin(&mut txn), SINK_CONNECTOR).unwrap().unwrap();

	assert_eq!(found.value, 0);
}
