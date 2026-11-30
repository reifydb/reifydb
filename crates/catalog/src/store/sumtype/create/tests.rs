// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::sumtype::{SumTypeKind, Variant},
	key::namespace::NamespaceSumTypeKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::{fragment::Fragment, value::sumtype::SumTypeId};

use super::*;
use crate::{CatalogStore, store::sumtype::shape::sumtype_namespace, test_utils::ensure_test_namespace};

#[test]
fn test_create_sumtype() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let variants = vec![
		Variant {
			tag: 0,
			name: "Active".to_string(),
			fields: vec![],
		},
		Variant {
			tag: 1,
			name: "Inactive".to_string(),
			fields: vec![],
		},
	];

	let to_create = SumTypeToCreate {
		name: Fragment::internal("Status"),
		namespace: test_namespace.id(),
		def: SumType {
			id: SumTypeId(0),
			namespace: test_namespace.id(),
			name: "Status".to_string(),
			variants: variants.clone(),
			kind: SumTypeKind::Enum,
		},
	};

	let result = CatalogStore::create_sumtype(&mut txn, to_create).unwrap();

	assert!(result.id.0 > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "Status");
	assert_eq!(result.variants, variants);
}

#[test]
fn test_create_sumtype_duplicate_error() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = SumTypeToCreate {
		name: Fragment::internal("Direction"),
		namespace: test_namespace.id(),
		def: SumType {
			id: SumTypeId(0),
			namespace: test_namespace.id(),
			name: "Direction".to_string(),
			variants: vec![Variant {
				tag: 0,
				name: "Up".to_string(),
				fields: vec![],
			}],
			kind: SumTypeKind::Enum,
		},
	};

	let result = CatalogStore::create_sumtype(&mut txn, to_create.clone()).unwrap();
	assert!(result.id.0 > 0);

	let err = CatalogStore::create_sumtype(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_003");
}

#[test]
fn test_create_event() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = SumTypeToCreate {
		name: Fragment::internal("UserCreated"),
		namespace: test_namespace.id(),
		def: SumType {
			id: SumTypeId(0),
			namespace: test_namespace.id(),
			name: "UserCreated".to_string(),
			variants: vec![],
			kind: SumTypeKind::Event,
		},
	};

	let result = CatalogStore::create_sumtype(&mut txn, to_create).unwrap();
	assert!(result.id.0 > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "UserCreated");
	assert_eq!(result.kind, SumTypeKind::Event);
}

#[test]
fn test_sumtype_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create1 = SumTypeToCreate {
		name: Fragment::internal("Color"),
		namespace: test_namespace.id(),
		def: SumType {
			id: SumTypeId(0),
			namespace: test_namespace.id(),
			name: "Color".to_string(),
			variants: vec![],
			kind: SumTypeKind::Enum,
		},
	};
	CatalogStore::create_sumtype(&mut txn, to_create1).unwrap();

	let to_create2 = SumTypeToCreate {
		name: Fragment::internal("Object"),
		namespace: test_namespace.id(),
		def: SumType {
			id: SumTypeId(0),
			namespace: test_namespace.id(),
			name: "Object".to_string(),
			variants: vec![],
			kind: SumTypeKind::Enum,
		},
	};
	CatalogStore::create_sumtype(&mut txn, to_create2).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceSumTypeKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let link = &links[0];
	let bytes = &link.bytes;
	let id2 = sumtype_namespace::get_id(EncodedCatalogRow::view(bytes));
	assert!(id2 > 0);
	assert_eq!(sumtype_namespace::get_name(EncodedCatalogRow::view(bytes)), "Object");

	let link = &links[1];
	let bytes = &link.bytes;
	let id1 = sumtype_namespace::get_id(EncodedCatalogRow::view(bytes));
	assert!(id2 > id1);
	assert_eq!(sumtype_namespace::get_name(EncodedCatalogRow::view(bytes)), "Color");
}
