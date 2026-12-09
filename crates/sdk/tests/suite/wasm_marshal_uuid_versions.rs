// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory;
use reifydb_sdk::common::extern_wasm::marshal::{marshal_columns_to_bytes, unmarshal_columns_from_bytes};
use reifydb_value::value::{
	Value,
	column_view::ColumnView,
	identity::IdentityId,
	system_columns::user_columns,
	uuid::{Uuid4, Uuid7},
};
use uuid::Uuid;

fn versioned(fill: u8, version: u8) -> Uuid {
	// The version nibble sits in byte 6 and the variant bits in byte 8, anything else is not a valid uuid.
	let mut bytes = [fill; 16];
	bytes[6] = (version << 4) | (fill & 0x0f);
	bytes[8] = 0x80 | (fill & 0x3f);
	Uuid::from_bytes(bytes)
}

fn round_trip(buffer: (FieldRef, ArrayRef)) -> (FieldRef, ArrayRef) {
	let rows = buffer.1.len();
	let bytes = marshal_columns_to_bytes(&[buffer], rows, &[]).unwrap();
	let batch = unmarshal_columns_from_bytes(&bytes).unwrap();
	let (field, array) = user_columns(&batch).next().unwrap();
	(field.clone(), array.clone())
}

fn refusal(buffer: (FieldRef, ArrayRef)) -> String {
	let rows = buffer.1.len();
	let bytes = marshal_columns_to_bytes(&[buffer], rows, &[]).unwrap();
	match unmarshal_columns_from_bytes(&bytes) {
		Ok(_) => panic!("the guest column must be refused"),
		Err(err) => format!("{err:?}"),
	}
}

#[test]
fn a_guest_uuid7_of_another_version_is_refused() {
	// Otherwise a guest stores bytes in a uuid7 column that are not a uuid v7.
	let message = refusal(factory::uuid7("u", vec![Uuid7(versioned(30, 7)), Uuid7(versioned(40, 4))]));

	assert!(message.contains("guest uuid7 at row 1 is a uuid v4, not a uuid v7"), "got: {message}");
}

#[test]
fn a_guest_uuid4_of_another_version_is_refused() {
	// Otherwise a guest stores bytes in a uuid4 column that are not a uuid v4.
	let message = refusal(factory::uuid4("u", vec![Uuid4(versioned(10, 4)), Uuid4(versioned(20, 7))]));

	assert!(message.contains("guest uuid4 at row 1 is a uuid v7, not a uuid v4"), "got: {message}");
}

#[test]
fn a_guest_identityid_of_another_version_is_refused() {
	// Otherwise a guest stores bytes in an identity id column that are not a uuid v7.
	let message = refusal(factory::identityid(
		"id",
		vec![IdentityId(Uuid7(versioned(1, 7))), IdentityId(Uuid7(versioned(2, 4)))],
	));

	assert!(message.contains("guest identity id at row 1 is a uuid v4, not a uuid v7"), "got: {message}");
}

#[test]
fn a_uuid7_column_crosses_the_wasm_marshal_unchanged() {
	// A version check that refuses valid values would break every uuid7 column, so they must come back exactly.
	let values = vec![Uuid7(versioned(30, 7)), Uuid7(versioned(40, 7))];
	let back = round_trip(factory::uuid7("u", values.clone()));
	let back = ColumnView::try_from(&back).unwrap();

	assert_eq!(back.get_value(0), Value::Uuid7(values[0].clone()));
	assert_eq!(back.get_value(1), Value::Uuid7(values[1].clone()));
}

#[test]
fn a_uuid4_column_crosses_the_wasm_marshal_unchanged() {
	// A version check that refuses valid values would break every uuid4 column, so they must come back exactly.
	let values = vec![Uuid4(versioned(10, 4)), Uuid4(versioned(20, 4))];
	let back = round_trip(factory::uuid4("u", values.clone()));
	let back = ColumnView::try_from(&back).unwrap();

	assert_eq!(back.get_value(0), Value::Uuid4(values[0].clone()));
	assert_eq!(back.get_value(1), Value::Uuid4(values[1].clone()));
}

#[test]
fn an_optional_uuid7_column_with_a_none_row_crosses_the_wasm_marshal() {
	// A none row carries nil bytes, so the version check must never look at it.
	let values = vec![Uuid7(versioned(30, 7)), Uuid7::default()];
	let back = round_trip(factory::uuid7_with_bitvec("u", values.clone(), vec![true, false]));
	let back = ColumnView::try_from(&back).unwrap();

	assert_eq!(back.get_value(0), Value::Uuid7(values[0].clone()));
	assert!(matches!(back.get_value(1), Value::None { .. }), "got {:?}", back.get_value(1));
}

#[test]
fn an_optional_uuid4_column_with_a_none_row_crosses_the_wasm_marshal() {
	// A none row carries nil bytes, so the version check must never look at it.
	let values = vec![Uuid4(versioned(10, 4)), Uuid4::default()];
	let back = round_trip(factory::uuid4_with_bitvec("u", values.clone(), vec![true, false]));
	let back = ColumnView::try_from(&back).unwrap();

	assert_eq!(back.get_value(0), Value::Uuid4(values[0].clone()));
	assert!(matches!(back.get_value(1), Value::None { .. }), "got {:?}", back.get_value(1));
}

#[test]
fn an_optional_identityid_column_with_a_none_row_crosses_the_wasm_marshal() {
	// A none row carries nil bytes, so a version check on every row would refuse a column whose values are all
	// valid.
	let values = vec![IdentityId(Uuid7(versioned(1, 7))), IdentityId::default()];
	let back = round_trip(factory::identityid_with_bitvec("id", values.clone(), vec![true, false]));
	let back = ColumnView::try_from(&back).unwrap();

	assert_eq!(back.get_value(0), Value::IdentityId(values[0].clone()));
	assert!(matches!(back.get_value(1), Value::None { .. }), "got {:?}", back.get_value(1));
}
