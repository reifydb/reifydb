// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::value::value_type::ValueType;

use super::*;
use crate::store::row_shape::create::create_row_shape;

fn fields() -> Vec<RowShapeField> {
	vec![RowShapeField::unconstrained("id", ValueType::Uint64)]
}

#[test]
fn a_stored_shape_reloads_under_the_family_it_was_created_with_not_deprecated() {
	let mut txn = create_test_admin_transaction();
	let shape = RowShape::new(RowFamily::Table, fields());
	create_row_shape(&mut Transaction::Admin(&mut txn), &shape).unwrap();

	let loaded =
		find_row_shape_by_fingerprint(&mut Transaction::Admin(&mut txn), shape.fingerprint()).unwrap().unwrap();

	assert_eq!(loaded.family(), RowFamily::Table);
	assert_eq!(loaded.header_size(), shape.header_size());
	assert_eq!(loaded.fingerprint(), shape.fingerprint());
}

#[test]
fn two_families_sharing_a_field_list_reload_as_two_distinct_shapes() {
	let mut txn = create_test_admin_transaction();
	let table = RowShape::new(RowFamily::Table, fields());
	let series = RowShape::new(RowFamily::Series, fields());
	create_row_shape(&mut Transaction::Admin(&mut txn), &table).unwrap();
	create_row_shape(&mut Transaction::Admin(&mut txn), &series).unwrap();

	let loaded_table =
		find_row_shape_by_fingerprint(&mut Transaction::Admin(&mut txn), table.fingerprint()).unwrap().unwrap();
	let loaded_series = find_row_shape_by_fingerprint(&mut Transaction::Admin(&mut txn), series.fingerprint())
		.unwrap()
		.unwrap();

	assert_eq!(loaded_table.family(), RowFamily::Table);
	assert_eq!(loaded_series.family(), RowFamily::Series);
}

#[test]
fn the_boot_scan_carries_the_family_through_as_well() {
	let mut txn = create_test_admin_transaction();
	let shape = RowShape::new(RowFamily::RingBuffer, fields());
	create_row_shape(&mut Transaction::Admin(&mut txn), &shape).unwrap();

	let loaded = load_all_row_shapes(&mut Transaction::Admin(&mut txn)).unwrap();

	let found = loaded.iter().find(|s| s.fingerprint() == shape.fingerprint()).unwrap();
	assert_eq!(found.family(), RowFamily::RingBuffer);
}
