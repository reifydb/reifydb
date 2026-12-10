// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr;

use reifydb_codec::row::{
	shape::{RowFamily, RowShape, RowShapeField},
	wire::encode_rows,
};
use reifydb_routine_abi::error::RoutineError;
use reifydb_sdk::common::extern_c::wire::status::EXTERN_C_OK;
use reifydb_value::{
	fragment::Fragment,
	value::value_type::{ValueType, type_spec::TypeSpec},
};

use super::{collect_output, procedure_host_callbacks};
use crate::procedure::callbacks::extern_c::rows::with_row_sink;

fn shape() -> RowShape {
	RowShape::new(
		RowFamily::Pod,
		vec![
			RowShapeField::unconstrained("count", ValueType::Int8),
			RowShapeField::unconstrained("label", ValueType::Utf8),
		],
	)
}

fn emit(bytes: &[u8]) -> i32 {
	let callbacks = procedure_host_callbacks();
	// SAFETY: bytes is readable for its length for the whole call, and the emit ignores its context pointer.
	unsafe { (callbacks.rows.emit)(ptr::null_mut(), bytes.as_ptr(), bytes.len()) }
}

#[test]
fn a_second_emit_in_one_call_fails_the_procedure_naming_it() {
	let bytes = encode_rows(&shape(), &[]).expect("an empty answer encodes");
	for guest_code in [0, -2] {
		let ((first, second), sink) = with_row_sink(|| (emit(&bytes), emit(&bytes)));
		assert_eq!(first, EXTERN_C_OK, "the first emit of a call is accepted");
		assert_ne!(second, EXTERN_C_OK, "the second emit of a call must be refused to the guest");

		let err = collect_output(&Fragment::internal("twice_emitter"), guest_code, sink)
			.expect_err("two emits in one call must fail the procedure");
		let RoutineError::ProcedureExecutionFailed {
			procedure,
			reason,
		} = err
		else {
			panic!("guest code {guest_code}: the two emits must surface as their own error, got: {err}");
		};
		assert_eq!(procedure.text(), "twice_emitter");
		assert!(reason.contains("more than once"), "unexpected reason: {reason}");
	}
}

#[test]
fn a_guest_answering_no_rows_keeps_its_columns() {
	let bytes = encode_rows(&shape(), &[]).expect("an empty answer encodes");
	let (code, sink) = with_row_sink(|| emit(&bytes));
	assert_eq!(code, EXTERN_C_OK);

	let output = collect_output(&Fragment::internal("empty_answer"), 0, sink).expect("an empty answer is fine");

	assert_eq!(
		output.columns,
		vec![
			("count".to_string(), TypeSpec::bare(ValueType::Int8)),
			("label".to_string(), TypeSpec::bare(ValueType::Utf8))
		]
	);
	assert!(output.rows.is_empty());
}

#[test]
fn a_guest_that_never_emits_answers_nothing() {
	let ((), sink) = with_row_sink(|| ());

	let output = collect_output(&Fragment::internal("silent"), 0, sink).expect("no emit is an empty answer");

	assert!(output.columns.is_empty());
	assert!(output.rows.is_empty());
}
