// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		id::object::{NamespaceId, TableId},
		partition::PartitionColumn,
	},
	key::namespace::NamespaceTableKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::fragment::Fragment;

use crate::{
	CatalogStore,
	store::table::{create::TableToCreate, shape::table_namespace},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_create_table() {
	let mut txn = create_test_admin_transaction();

	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = TableToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("test_table"),
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
	};

	let result = CatalogStore::create_table(&mut txn, to_create.clone()).unwrap();
	assert_eq!(result.id, TableId(16385));
	assert_eq!(result.namespace, NamespaceId(16385));
	assert_eq!(result.name, "test_table");

	let err = CatalogStore::create_table(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_003");
}

#[test]
fn test_table_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = TableToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("test_table"),
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
	};

	CatalogStore::create_table(&mut txn, to_create).unwrap();

	let to_create = TableToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("another_table"),
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
	};

	CatalogStore::create_table(&mut txn, to_create).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceTableKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let link = &links[1];
	let bytes = &link.bytes;
	assert_eq!(table_namespace::get_id(EncodedCatalogRow::view(bytes)), 16385);
	assert_eq!(table_namespace::get_name(EncodedCatalogRow::view(bytes)), "test_table");

	let link = &links[0];
	let bytes = &link.bytes;
	assert_eq!(table_namespace::get_id(EncodedCatalogRow::view(bytes)), 16386);
	assert_eq!(table_namespace::get_name(EncodedCatalogRow::view(bytes)), "another_table");
}

use reifydb_core::common::TimeDomain;
use reifydb_transaction::transaction::Transaction;

#[test]
fn an_event_time_declaration_round_trips_through_the_catalog() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_table(
		&mut txn,
		TableToCreate {
			namespace: test_namespace.id(),
			name: Fragment::internal("trades"),
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Event {
				ts: "block_time".to_string(),
			},
		},
	)
	.unwrap();

	assert_eq!(created.time.ts(), Some("block_time"));

	let loaded = CatalogStore::find_table(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("table must be findable after creation");

	assert_eq!(
		loaded.time,
		TimeSource::Event {
			ts: "block_time".to_string()
		}
	);
}
#[test]
fn a_processing_table_round_trips_with_no_populator() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_table(
		&mut txn,
		TableToCreate {
			namespace: test_namespace.id(),
			name: Fragment::internal("audit"),
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Processing,
		},
	)
	.unwrap();

	assert_eq!(created.time, TimeSource::Processing);
	assert_eq!(created.time.ts(), None, "processing time must name no populator");
	assert_eq!(created.time.domain(), TimeDomain::Processing);
}

#[test]
fn a_partition_list_round_trips_with_the_mode_of_each_column() {
	// the stored list must keep each mode, otherwise a reloaded table keys a marked column by its id.
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);
	let partition_by = vec![PartitionColumn::value("mint"), PartitionColumn::stored("day")];

	let created = CatalogStore::create_table(
		&mut txn,
		TableToCreate {
			namespace: test_namespace.id(),
			name: Fragment::internal("swaps"),
			columns: vec![],
			partition_by: partition_by.clone(),
			time: TimeSource::Processing,
		},
	)
	.unwrap();

	let loaded = CatalogStore::find_table(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("table must be findable after creation");
	assert_eq!(created.partition_by, partition_by);
	assert_eq!(loaded.partition_by, partition_by);
}

#[test]
fn a_partition_column_name_holding_the_mode_separator_is_refused() {
	// a colon in a name must never be stored, otherwise the reloaded list reads it as a mode.
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let refused = CatalogStore::create_table(
		&mut txn,
		TableToCreate {
			namespace: test_namespace.id(),
			name: Fragment::internal("swaps"),
			columns: vec![],
			partition_by: vec![PartitionColumn::stored("mint:value")],
			time: TimeSource::Processing,
		},
	)
	.unwrap_err();

	assert!(refused.to_string().contains("must not contain a column name with ':'"), "{refused}");
}
