// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	shape::{RowFamily, RowShape, RowShapeField},
	view::{Row, RowOverlayIndex, RowSlot},
	wire::encode_rows,
};
use reifydb_routine_abi::error::RoutineError;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		identity::IdentityId,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use uuid::Uuid;

use super::{checked_output, decoded_output};

fn guest_bytes() -> Vec<u8> {
	let shape = RowShape::new(
		RowFamily::Pod,
		vec![
			RowShapeField::unconstrained("n", ValueType::Int32),
			RowShapeField::unconstrained("s", ValueType::Utf8),
		],
	);
	let rows: Vec<Row> = (0..2)
		.map(|i| {
			Row::new(
				Default::default(),
				[Value::Int32(i), Value::Utf8(format!("row-{i}"))].into_iter().collect(),
			)
		})
		.collect();
	encode_rows(&shape, &rows).unwrap()
}

#[test]
fn a_whole_guest_output_decodes_to_its_shape_columns_and_rows() {
	let output = decoded_output(&guest_bytes()).unwrap();
	assert_eq!(
		output.columns,
		vec![
			("n".to_string(), TypeSpec::bare(ValueType::Int32)),
			("s".to_string(), TypeSpec::bare(ValueType::Utf8))
		]
	);
	assert_eq!(output.rows.len(), 2);
	for (i, row) in output.rows.iter().enumerate() {
		assert_eq!(row.value(overlay_slot(0)), Value::Int32(i as i32));
		assert_eq!(row.value(overlay_slot(1)), Value::Utf8(format!("row-{i}")));
	}
}

#[test]
fn every_truncated_guest_output_is_an_error_not_a_panic() {
	let bytes = guest_bytes();
	for len in 0..bytes.len() {
		assert!(
			decoded_output(&bytes[..len]).is_err(),
			"a {len} of {} byte output must be refused",
			bytes.len()
		);
	}
}

#[test]
fn rows_that_come_with_an_empty_shape_are_refused_naming_the_procedure() {
	let shape = RowShape::new(RowFamily::Pod, vec![]);
	let rows: Vec<Row> = (0..3).map(|_| Row::new(Default::default(), Default::default())).collect();
	let output = decoded_output(&encode_rows(&shape, &rows).unwrap()).unwrap();
	let err =
		checked_output(&Fragment::internal("shapeless"), output).expect_err("rows without columns are refused");
	let RoutineError::ProcedureExecutionFailed {
		procedure,
		reason,
	} = err
	else {
		panic!("the refusal must name the procedure, got: {err}");
	};
	assert_eq!(procedure.text(), "shapeless");
	assert_eq!(reason, "guest sent 3 rows but no columns");
}

#[test]
fn an_empty_shape_with_no_rows_is_an_empty_answer() {
	let shape = RowShape::new(RowFamily::Pod, vec![]);
	let output = decoded_output(&encode_rows(&shape, &[]).unwrap()).unwrap();
	let output = checked_output(&Fragment::internal("quiet"), output).expect("no rows and no columns is fine");
	assert!(output.columns.is_empty() && output.rows.is_empty());
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}

fn versioned(fill: u8, version: u8) -> Uuid {
	// Version nibble in byte 6 and variant bits in byte 8, otherwise the bytes are not a valid uuid.
	let mut bytes = [fill; 16];
	bytes[6] = (version << 4) | (fill & 0x0f);
	bytes[8] = 0x80 | (fill & 0x3f);
	Uuid::from_bytes(bytes)
}

fn one_column_bytes(value_type: ValueType, values: Vec<Value>) -> Vec<u8> {
	let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::unconstrained("u", value_type)]);
	let rows: Vec<Row> =
		values.into_iter().map(|value| Row::new(Default::default(), [value].into_iter().collect())).collect();
	encode_rows(&shape, &rows).unwrap()
}

fn refusal(value_type: ValueType, values: Vec<Value>) -> String {
	match decoded_output(&one_column_bytes(value_type, values)) {
		Ok(_) => panic!("the guest column must be refused"),
		Err(err) => err.to_string(),
	}
}

fn round_trip(value_type: ValueType, values: Vec<Value>) -> Vec<Value> {
	let output = decoded_output(&one_column_bytes(value_type, values)).unwrap();
	output.rows.iter().map(|row| row.value(overlay_slot(0))).collect()
}

#[test]
fn a_guest_uuid7_of_another_version_is_refused() {
	// Otherwise a guest stores bytes in a uuid7 column that are not a uuid v7.
	let message = refusal(
		ValueType::Uuid7,
		vec![Value::Uuid7(Uuid7(versioned(30, 7))), Value::Uuid7(Uuid7(versioned(40, 4)))],
	);
	assert!(message.contains("guest uuid7 at row 1 is a uuid v4, not a uuid v7"), "got: {message}");
}

#[test]
fn a_guest_uuid4_of_another_version_is_refused() {
	// Otherwise a guest stores bytes in a uuid4 column that are not a uuid v4.
	let message = refusal(
		ValueType::Uuid4,
		vec![Value::Uuid4(Uuid4(versioned(10, 4))), Value::Uuid4(Uuid4(versioned(20, 7)))],
	);
	assert!(message.contains("guest uuid4 at row 1 is a uuid v7, not a uuid v4"), "got: {message}");
}

#[test]
fn a_guest_identityid_of_another_version_is_refused() {
	// Otherwise a guest stores bytes in an identity id column that are not a uuid v7.
	let message = refusal(
		ValueType::IdentityId,
		vec![
			Value::IdentityId(IdentityId(Uuid7(versioned(1, 7)))),
			Value::IdentityId(IdentityId(Uuid7(versioned(2, 4)))),
		],
	);
	assert!(message.contains("guest identity id at row 1 is a uuid v4, not a uuid v7"), "got: {message}");
}

#[test]
fn a_uuid7_column_crosses_the_wasm_boundary_unchanged() {
	// A version check that refuses valid values would break every uuid7 column, so they must come back exactly.
	let values = vec![Value::Uuid7(Uuid7(versioned(30, 7))), Value::Uuid7(Uuid7(versioned(40, 7)))];
	assert_eq!(round_trip(ValueType::Uuid7, values.clone()), values);
}

#[test]
fn a_uuid4_column_crosses_the_wasm_boundary_unchanged() {
	// A version check that refuses valid values would break every uuid4 column, so they must come back exactly.
	let values = vec![Value::Uuid4(Uuid4(versioned(10, 4))), Value::Uuid4(Uuid4(versioned(20, 4)))];
	assert_eq!(round_trip(ValueType::Uuid4, values.clone()), values);
}

#[test]
fn an_optional_uuid7_column_with_a_none_row_crosses_the_wasm_boundary() {
	// A none row carries nil bytes, so the version check must never look at it.
	let defined = Value::Uuid7(Uuid7(versioned(30, 7)));
	let back = round_trip(ValueType::Uuid7, vec![defined.clone(), Value::none_of(ValueType::Uuid7)]);
	assert_eq!(back[0], defined);
	assert!(matches!(back[1], Value::None { .. }), "got {:?}", back[1]);
}

#[test]
fn an_optional_uuid4_column_with_a_none_row_crosses_the_wasm_boundary() {
	// A none row carries nil bytes, so the version check must never look at it.
	let defined = Value::Uuid4(Uuid4(versioned(10, 4)));
	let back = round_trip(ValueType::Uuid4, vec![defined.clone(), Value::none_of(ValueType::Uuid4)]);
	assert_eq!(back[0], defined);
	assert!(matches!(back[1], Value::None { .. }), "got {:?}", back[1]);
}

#[test]
fn an_optional_identityid_column_with_a_none_row_crosses_the_wasm_boundary() {
	// A none row carries nil bytes, so a version check on every row would refuse an all-valid column.
	let defined = Value::IdentityId(IdentityId(Uuid7(versioned(1, 7))));
	let back = round_trip(ValueType::IdentityId, vec![defined.clone(), Value::none_of(ValueType::IdentityId)]);
	assert_eq!(back[0], defined);
	assert!(matches!(back[1], Value::None { .. }), "got {:?}", back[1]);
}
