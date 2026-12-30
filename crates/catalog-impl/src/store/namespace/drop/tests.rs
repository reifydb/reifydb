// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::{flow::FlowToCreate, name::NameAllowed};
use reifydb_model::{flow::dag::FlowDag, interface::catalog::id::object::NamespaceId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use crate::{
	CatalogStore,
	cache::CatalogCache,
	catalog::CatalogImpl,
	store::{
		dictionary::create::DictionaryToCreate, namespace::create::NamespaceToCreate,
		sequence::flow::next_flow_id,
	},
	test_utils::{create_namespace, create_sumtype, create_table, create_view},
};

#[test]
fn test_drop_namespace() {
	let mut txn = create_test_admin_transaction();

	let created = CatalogStore::create_namespace(
		&mut txn,
		NamespaceToCreate {
			namespace_fragment: Some(Fragment::internal("test_ns")),
			name: "test_ns".to_string(),
			local_name: "test_ns".to_string(),
			parent_id: NamespaceId::ROOT,
			grpc: None,
			token: None,
		},
	)
	.unwrap();

	let found = CatalogStore::find_namespace_by_name(&mut Transaction::Admin(&mut txn), "test_ns").unwrap();
	assert!(found.is_some());

	CatalogStore::drop_namespace(&mut txn, created.id()).unwrap();

	let found = CatalogStore::find_namespace_by_name(&mut Transaction::Admin(&mut txn), "test_ns").unwrap();
	assert!(found.is_none());
}

#[test]
fn test_drop_nonexistent_namespace() {
	let mut txn = create_test_admin_transaction();

	let non_existent = NamespaceId(999999);
	let result = CatalogStore::drop_namespace(&mut txn, non_existent);
	assert!(result.is_ok());
}

#[test]
fn test_drop_namespace_cascades_to_children() {
	let mut txn = create_test_admin_transaction();

	let ns = create_namespace(&mut txn, "cascade_ns");

	create_table(&mut txn, "cascade_ns", "child_table", &[]);
	create_view(&mut txn, "cascade_ns", "child_view", &[]);
	let catalog = CatalogImpl::new(CatalogCache::new());
	let flow_id = next_flow_id(&mut txn).unwrap();
	catalog.create_flow(
		&mut txn,
		FlowToCreate {
			name: Fragment::internal("child_flow"),
			namespace: ns.id(),
			allowed: NameAllowed::default(),
		},
		FlowDag::builder(flow_id).build(),
	)
	.unwrap();
	create_sumtype(&mut txn, "cascade_ns", "child_sumtype", vec![]);
	let dict = CatalogStore::create_dictionary(
		&mut txn,
		DictionaryToCreate {
			namespace: ns.id(),
			name: Fragment::internal("child_dict"),
			value_type: ValueType::Utf8,
			id_type: ValueType::Uint16,
		},
	)
	.unwrap();

	assert!(CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_table")
		.unwrap()
		.is_some());
	assert!(CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_view")
		.unwrap()
		.is_some());
	assert!(CatalogStore::find_flow_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_flow")
		.unwrap()
		.is_some());
	assert!(CatalogStore::find_sumtype_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_sumtype")
		.unwrap()
		.is_some());
	assert!(CatalogStore::find_dictionary(&mut Transaction::Admin(&mut txn), dict.id).unwrap().is_some());

	catalog.drop_namespace(&mut txn, ns.clone()).unwrap();

	assert!(CatalogStore::find_namespace_by_name(&mut Transaction::Admin(&mut txn), "cascade_ns")
		.unwrap()
		.is_none());

	assert!(CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_table")
		.unwrap()
		.is_none());
	assert!(CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_view")
		.unwrap()
		.is_none());
	assert!(CatalogStore::find_flow_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_flow")
		.unwrap()
		.is_none());
	assert!(CatalogStore::find_sumtype_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "child_sumtype")
		.unwrap()
		.is_none());
	assert!(CatalogStore::find_dictionary(&mut Transaction::Admin(&mut txn), dict.id).unwrap().is_none());
}
