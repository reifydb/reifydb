// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_value::value::value_type::ValueType;

use super::*;
use crate::store::row_shape::create::create_row_shape;

fn fields() -> Vec<RowShapeField> {
	vec![RowShapeField::of("id", ValueType::Uint64)]
}

#[test]
fn a_stored_shape_reloads_under_the_family_it_was_created_with_not_deprecated() {
	let mut txn = create_test_admin_transaction();
	let shape = RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(1));
	create_row_shape(&mut Transaction::Admin(&mut txn), &shape).unwrap();

	let loaded = find_row_shape_by_id(&mut Transaction::Admin(&mut txn), shape.id()).unwrap().unwrap();

	assert_eq!(loaded.family(), RowFamily::Table);
	assert_eq!(loaded.header_size(), shape.header_size());
	assert_eq!(loaded.fingerprint(), shape.fingerprint());
}

#[test]
fn two_families_sharing_a_field_list_reload_as_two_distinct_shapes() {
	let mut txn = create_test_admin_transaction();
	let table = RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(1));
	let series = RegisteredRowShape::new(RowShape::new(RowFamily::Series, fields()), RowShapeId(2));
	create_row_shape(&mut Transaction::Admin(&mut txn), &table).unwrap();
	create_row_shape(&mut Transaction::Admin(&mut txn), &series).unwrap();

	let loaded_table = find_row_shape_by_id(&mut Transaction::Admin(&mut txn), table.id()).unwrap().unwrap();
	let loaded_series = find_row_shape_by_id(&mut Transaction::Admin(&mut txn), series.id()).unwrap().unwrap();

	assert_eq!(loaded_table.family(), RowFamily::Table);
	assert_eq!(loaded_series.family(), RowFamily::Series);
}

#[test]
fn the_fingerprint_index_points_each_family_at_its_own_id() {
	let mut txn = create_test_admin_transaction();
	let table = RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(1));
	let series = RegisteredRowShape::new(RowShape::new(RowFamily::Series, fields()), RowShapeId(2));
	create_row_shape(&mut Transaction::Admin(&mut txn), &table).unwrap();
	create_row_shape(&mut Transaction::Admin(&mut txn), &series).unwrap();

	// DDL dedup goes through this index, so a collision would hand a series the table's id
	let found_table =
		find_row_shape_id_by_fingerprint(&mut Transaction::Admin(&mut txn), table.fingerprint()).unwrap();
	let found_series =
		find_row_shape_id_by_fingerprint(&mut Transaction::Admin(&mut txn), series.fingerprint()).unwrap();

	assert_eq!(found_table, Some(RowShapeId(1)));
	assert_eq!(found_series, Some(RowShapeId(2)));
}

#[test]
fn an_unregistered_id_finds_nothing() {
	let mut txn = create_test_admin_transaction();
	let shape = RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(1));
	create_row_shape(&mut Transaction::Admin(&mut txn), &shape).unwrap();

	assert!(find_row_shape_by_id(&mut Transaction::Admin(&mut txn), RowShapeId(2)).unwrap().is_none());
}

#[test]
fn the_boot_scan_carries_the_family_through_as_well() {
	let mut txn = create_test_admin_transaction();
	let shape = RegisteredRowShape::new(RowShape::new(RowFamily::RingBuffer, fields()), RowShapeId(7));
	create_row_shape(&mut Transaction::Admin(&mut txn), &shape).unwrap();

	let loaded = load_all_row_shapes(&mut Transaction::Admin(&mut txn)).unwrap();

	let found = loaded.iter().find(|s| s.id() == shape.id()).unwrap();
	assert_eq!(found.family(), RowFamily::RingBuffer);
	assert_eq!(found.fingerprint(), shape.fingerprint());
}
