// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
	value_call::assert_declared_columns,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

struct DeclaresInt32AnswersUtf8 {
	info: RoutineInfo,
}

impl Procedure for DeclaresInt32AnswersUtf8 {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(vec![("n".to_string(), TypeSpec::bare(ValueType::Int32))])
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for DeclaresInt32AnswersUtf8 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(
		&self,
		_ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		unreachable!("the test hands assert_declared_columns an answer directly")
	}
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "it declared")]
fn an_answered_column_type_that_differs_from_the_declared_one_trips_the_check() {
	// A procedure answering a type other than the one it declares would let callers plan on a result set that never
	// comes.
	let procedure = DeclaresInt32AnswersUtf8 {
		info: RoutineInfo::new("test::declares_int32"),
	};
	let answer = ProcedureOutput {
		columns: vec![("n".to_string(), TypeSpec::bare(ValueType::Utf8))],
		rows: vec![Row::new(Default::default(), [Value::Utf8("one".to_string())].into_iter().collect())],
	};
	assert_declared_columns(&procedure, &answer)
		.expect("the declared-type check must trip before any batch is built");
}
