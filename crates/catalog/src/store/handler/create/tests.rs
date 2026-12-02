// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::id::{object::NamespaceId, routine::HandlerId},
	key::namespace::NamespaceHandlerKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::{
	fragment::Fragment,
	value::sumtype::{SumTypeId, VariantRef},
};

use crate::{
	CatalogStore,
	store::handler::{create::HandlerToCreate, shape::handler_namespace},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_create_handler() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let to_create = HandlerToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("test_handler"),
		variant: VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 1,
		},
		body_source: "return 42;".to_string(),
	};

	let result = CatalogStore::create_handler(&mut txn, to_create.clone()).unwrap();
	assert_eq!(result.id, HandlerId(16385));
	assert_eq!(result.namespace, NamespaceId(16385));
	assert_eq!(result.name, "test_handler");
	assert_eq!(result.variant.sumtype_id, SumTypeId(0));
	assert_eq!(result.variant.variant_tag, 1);
	assert_eq!(result.body_source, "return 42;");

	let err = CatalogStore::create_handler(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_003");
}

#[test]
fn test_handler_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let to_create = HandlerToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("test_handler"),
		variant: VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		body_source: String::new(),
	};
	CatalogStore::create_handler(&mut txn, to_create).unwrap();

	let to_create = HandlerToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("another_handler"),
		variant: VariantRef {
			sumtype_id: SumTypeId(0),
			variant_tag: 0,
		},
		body_source: String::new(),
	};
	CatalogStore::create_handler(&mut txn, to_create).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceHandlerKey::full_scan(namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let link = &links[0];
	let bytes = &link.bytes;
	assert_eq!(handler_namespace::get_id(EncodedCatalogRow::view(bytes)), 16386);
	assert_eq!(handler_namespace::get_name(EncodedCatalogRow::view(bytes)), "another_handler");

	let link = &links[1];
	let bytes = &link.bytes;
	assert_eq!(handler_namespace::get_id(EncodedCatalogRow::view(bytes)), 16385);
	assert_eq!(handler_namespace::get_name(EncodedCatalogRow::view(bytes)), "test_handler");
}
