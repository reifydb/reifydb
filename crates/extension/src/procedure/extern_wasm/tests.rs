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
	value::{Value, value_type::ValueType},
};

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
	assert_eq!(output.columns, vec![("n".to_string(), ValueType::Int32), ("s".to_string(), ValueType::Utf8)]);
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
