// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{Row, RowOverlayIndex, RowSlot};
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		identity::IdentityId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::no_analyzer::NoAnalyzer;

struct ReportsNoneArguments {
	info: RoutineInfo,
}

impl Procedure for ReportsNoneArguments {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(vec![
			("saw_none".to_string(), TypeSpec::bare(ValueType::Bool)),
			("arg".to_string(), TypeSpec::optional(ValueType::Int32)),
		])
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for ReportsNoneArguments {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Bool
	}

	fn execute(
		&self,
		_ctx: &mut ProcedureContext<'a, 'tx>,
		args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let saw_none = matches!(args[0], Value::None { .. });
		Ok(ProcedureOutput {
			columns: self.output().expect("the procedure declares its columns"),
			rows: vec![Row::new(
				Default::default(),
				[Value::Bool(saw_none), args[0].clone()].into_iter().collect(),
			)],
		})
	}
}

fn call_with(arg: Value) -> ProcedureOutput {
	let t = TestEngine::new();
	let services = t.inner().services();
	let catalog = services.catalog.clone();
	let params = Params::None;
	let identity = IdentityId::system();
	let mut txn = t.inner().begin_command(identity).expect("command transaction");
	let mut tx = Transaction::Command(&mut txn);
	let mut ctx = ProcedureContext {
		fragment: Fragment::internal("reports_none_arguments"),
		identity,
		row_count: 1,
		runtime_context: &services.runtime_context,
		tx: &mut tx,
		params: &params,
		catalog: &catalog,
		routines: &services.routines,
		ioc: &services.ioc,
		analyzer: &NoAnalyzer,
	};
	let procedure = ReportsNoneArguments {
		info: RoutineInfo::new("reports_none_arguments"),
	};
	procedure.execute(&mut ctx, &[arg]).expect("the call succeeds")
}

fn cell(output: &ProcedureOutput, row: usize, column: u16) -> Value {
	output.rows[row].value(overlay_slot(usize::from(column)))
}

#[test]
fn a_procedure_with_a_none_argument_runs_and_sees_the_none() {
	// With propagation the body never runs on a none argument, so a procedure could never act on a none.
	let output = call_with(Value::none_of(ValueType::Int32));
	assert_eq!(output.rows.len(), 1, "the body must run and answer its one row");
	assert_eq!(
		output.columns[0],
		("saw_none".to_string(), TypeSpec::bare(ValueType::Bool)),
		"the column must come from the body with no none layer, not a none stand-in"
	);
	assert_eq!(cell(&output, 0, 0), Value::Bool(true), "the body must see the none argument");
	assert!(matches!(cell(&output, 0, 1), Value::None { .. }), "the none argument must reach the body unchanged");
}

#[test]
fn a_procedure_with_a_defined_argument_sees_the_value() {
	// A body that saw a none or a rewritten value here would mean arguments are masked or replaced on the way in.
	let output = call_with(Value::Int32(1));
	assert_eq!(output.rows.len(), 1, "the body must run and answer its one row");
	assert_eq!(cell(&output, 0, 0), Value::Bool(false), "the body must not see a none for a defined argument");
	assert_eq!(cell(&output, 0, 1), Value::Int32(1), "the body must see the argument value 1");
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
