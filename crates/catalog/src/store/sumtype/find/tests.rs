// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{id::object::NamespaceId, sumtype::SumTypeKind};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::sumtype::SumTypeId;

use crate::{
	CatalogStore,
	test_utils::{create_event, create_namespace, ensure_test_namespace},
};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_event(&mut txn, "namespace_one", "event_one", vec![]);
	create_event(&mut txn, "namespace_two", "event_two", vec![]);
	create_event(&mut txn, "namespace_three", "event_three", vec![]);

	let result =
		CatalogStore::find_sumtype_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16387), "event_two")
			.unwrap()
			.unwrap();
	assert_eq!(result.id, SumTypeId(16386));
	assert_eq!(result.namespace, NamespaceId(16387));
	assert_eq!(result.name, "event_two");
	assert_eq!(result.kind, SumTypeKind::Event);
}

#[test]
fn test_empty() {
	let mut txn = create_test_admin_transaction();

	let result =
		CatalogStore::find_sumtype_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16385), "some_event")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_event() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_event(&mut txn, "namespace_one", "event_one", vec![]);
	create_event(&mut txn, "namespace_two", "event_two", vec![]);
	create_event(&mut txn, "namespace_three", "event_three", vec![]);

	let result = CatalogStore::find_sumtype_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId(16385),
		"event_nonexistent",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_namespace() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_event(&mut txn, "namespace_one", "event_one", vec![]);
	create_event(&mut txn, "namespace_two", "event_two", vec![]);
	create_event(&mut txn, "namespace_three", "event_three", vec![]);

	let result = CatalogStore::find_sumtype_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId::DEFAULT,
		"event_two",
	)
	.unwrap();
	assert!(result.is_none());
}
