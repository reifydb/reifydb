// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::id::{connector::SinkId, object::NamespaceId},
	key::namespace::NamespaceSinkKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::fragment::Fragment;

use crate::{
	CatalogStore,
	store::sink::{create::SinkToCreate, shape::sink_namespace},
	test_utils::{create_namespace, ensure_test_namespace},
};

#[test]
fn test_create_sink() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = SinkToCreate {
		name: Fragment::internal("test_sink"),
		namespace: test_namespace.id(),
		source_namespace: test_namespace.id(),
		source_name: "source_table".to_string(),
		connector: "kafka".to_string(),
		config: vec![("key".to_string(), "value".to_string())],
	};

	let result = CatalogStore::create_sink(&mut txn, to_create.clone()).unwrap();
	assert_eq!(result.id, SinkId(1));
	assert_eq!(result.namespace, NamespaceId(16385));
	assert_eq!(result.name, "test_sink");
	assert_eq!(result.connector, "kafka");
	assert_eq!(result.config, vec![("key".to_string(), "value".to_string())]);
}

#[test]
fn test_create_sink_duplicate() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = SinkToCreate {
		name: Fragment::internal("test_sink"),
		namespace: test_namespace.id(),
		source_namespace: test_namespace.id(),
		source_name: "source_table".to_string(),
		connector: "kafka".to_string(),
		config: vec![("key".to_string(), "value".to_string())],
	};

	CatalogStore::create_sink(&mut txn, to_create.clone()).unwrap();

	let err = CatalogStore::create_sink(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_061");
}

#[test]
fn test_sink_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = SinkToCreate {
		name: Fragment::internal("sink_one"),
		namespace: test_namespace.id(),
		source_namespace: test_namespace.id(),
		source_name: "source_table".to_string(),
		connector: "kafka".to_string(),
		config: vec![("key".to_string(), "value".to_string())],
	};
	CatalogStore::create_sink(&mut txn, to_create).unwrap();

	let to_create = SinkToCreate {
		name: Fragment::internal("sink_two"),
		namespace: test_namespace.id(),
		source_namespace: test_namespace.id(),
		source_name: "source_table".to_string(),
		connector: "postgres".to_string(),
		config: vec![("key".to_string(), "value".to_string())],
	};
	CatalogStore::create_sink(&mut txn, to_create).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceSinkKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let mut found_sink_one = false;
	let mut found_sink_two = false;

	for link in &links {
		let bytes = &link.bytes;
		let id = sink_namespace::get_id(EncodedCatalogRow::view(bytes));
		let name = sink_namespace::get_name(EncodedCatalogRow::view(bytes));

		match name {
			"sink_one" => {
				assert_eq!(id, 1);
				found_sink_one = true;
			}
			"sink_two" => {
				assert_eq!(id, 2);
				found_sink_two = true;
			}
			_ => panic!("Unexpected sink name: {}", name),
		}
	}

	assert!(found_sink_one, "sink_one not found in namespace links");
	assert!(found_sink_two, "sink_two not found in namespace links");
}

#[test]
fn test_create_sink_multiple_namespaces() {
	let mut txn = create_test_admin_transaction();
	let namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	let to_create = SinkToCreate {
		name: Fragment::internal("shared_name"),
		namespace: namespace_one.id(),
		source_namespace: namespace_one.id(),
		source_name: "source_table".to_string(),
		connector: "kafka".to_string(),
		config: vec![("key".to_string(), "value".to_string())],
	};
	CatalogStore::create_sink(&mut txn, to_create).unwrap();

	let to_create = SinkToCreate {
		name: Fragment::internal("shared_name"),
		namespace: namespace_two.id(),
		source_namespace: namespace_two.id(),
		source_name: "source_table".to_string(),
		connector: "kafka".to_string(),
		config: vec![("key".to_string(), "value".to_string())],
	};
	let result = CatalogStore::create_sink(&mut txn, to_create).unwrap();
	assert_eq!(result.name, "shared_name");
	assert_eq!(result.namespace, namespace_two.id());
}
