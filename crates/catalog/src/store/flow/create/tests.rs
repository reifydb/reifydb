// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{
		flow::{FlowId, FlowStatus},
		id::object::NamespaceId,
	},
	key::namespace::NamespaceFlowKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::fragment::Fragment;

use crate::{
	CatalogStore,
	store::{
		flow::{create::FlowToCreate, shape::flow_namespace},
		sequence::flow::next_flow_id,
	},
	test_utils::{create_namespace, ensure_test_namespace},
};

#[test]
fn test_create_flow() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = FlowToCreate {
		name: Fragment::internal("test_flow"),
		namespace: test_namespace.id(),
	};

	let flow_id = next_flow_id(&mut txn).unwrap();
	let result = CatalogStore::create_flow(&mut txn, flow_id, to_create.clone()).unwrap();
	assert_eq!(result.id, FlowId(1));
	assert_eq!(result.namespace, NamespaceId(16385));
	assert_eq!(result.name, "test_flow");
	assert_eq!(result.status, FlowStatus::Active);

	let flow_id = next_flow_id(&mut txn).unwrap();
	let err = CatalogStore::create_flow(&mut txn, flow_id, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_030");
}

#[test]
fn test_flow_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = FlowToCreate {
		name: Fragment::internal("flow_one"),
		namespace: test_namespace.id(),
	};
	let flow_id = next_flow_id(&mut txn).unwrap();
	CatalogStore::create_flow(&mut txn, flow_id, to_create).unwrap();

	let to_create = FlowToCreate {
		name: Fragment::internal("flow_two"),
		namespace: test_namespace.id(),
	};
	let flow_id = next_flow_id(&mut txn).unwrap();
	CatalogStore::create_flow(&mut txn, flow_id, to_create).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceFlowKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let mut found_flow_one = false;
	let mut found_flow_two = false;

	for link in &links {
		let bytes = &link.bytes;
		let id = flow_namespace::get_id(EncodedCatalogRow::view(bytes));
		let name = flow_namespace::get_name(EncodedCatalogRow::view(bytes));

		match name {
			"flow_one" => {
				assert_eq!(id, 1);
				found_flow_one = true;
			}
			"flow_two" => {
				assert_eq!(id, 2);
				found_flow_two = true;
			}
			_ => panic!("Unexpected flow name: {}", name),
		}
	}

	assert!(found_flow_one, "flow_one not found in namespace links");
	assert!(found_flow_two, "flow_two not found in namespace links");
}

#[test]
fn test_create_flow_multiple_namespaces() {
	let mut txn = create_test_admin_transaction();
	let namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	let to_create = FlowToCreate {
		name: Fragment::internal("shared_name"),
		namespace: namespace_one.id(),
	};
	let flow_id = next_flow_id(&mut txn).unwrap();
	CatalogStore::create_flow(&mut txn, flow_id, to_create).unwrap();

	let to_create = FlowToCreate {
		name: Fragment::internal("shared_name"),
		namespace: namespace_two.id(),
	};
	let flow_id = next_flow_id(&mut txn).unwrap();
	let result = CatalogStore::create_flow(&mut txn, flow_id, to_create).unwrap();
	assert_eq!(result.name, "shared_name");
	assert_eq!(result.namespace, namespace_two.id());
}
