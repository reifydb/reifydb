// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::{object::NamespaceId, routine::HandlerId};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::sumtype::{SumTypeId, VariantRef};

use crate::{
	CatalogStore,
	test_utils::{create_handler, create_namespace, ensure_test_namespace},
};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_handler(
		&mut txn,
		"namespace_one",
		"handler_one",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);
	create_handler(
		&mut txn,
		"namespace_two",
		"handler_two",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);
	create_handler(
		&mut txn,
		"namespace_three",
		"handler_three",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);

	let result = CatalogStore::find_handler_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId(16387),
		"handler_two",
	)
	.unwrap()
	.unwrap();
	assert_eq!(result.id, HandlerId(16386));
	assert_eq!(result.namespace, NamespaceId(16387));
	assert_eq!(result.name, "handler_two");
}

#[test]
fn test_empty() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_handler_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId(16385),
		"some_handler",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_handler() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_handler(
		&mut txn,
		"namespace_one",
		"handler_one",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);
	create_handler(
		&mut txn,
		"namespace_two",
		"handler_two",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);
	create_handler(
		&mut txn,
		"namespace_three",
		"handler_three",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);

	let result = CatalogStore::find_handler_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId(16385),
		"handler_nonexistent",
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

	create_handler(
		&mut txn,
		"namespace_one",
		"handler_one",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);
	create_handler(
		&mut txn,
		"namespace_two",
		"handler_two",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);
	create_handler(
		&mut txn,
		"namespace_three",
		"handler_three",
		VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		"",
	);

	let result = CatalogStore::find_handler_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId::DEFAULT,
		"handler_two",
	)
	.unwrap();
	assert!(result.is_none());
}
