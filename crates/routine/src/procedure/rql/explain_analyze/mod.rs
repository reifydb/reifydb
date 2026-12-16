// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, analyze::explain_analyze_columns, context::ProcedureContext,
	error::RoutineError, output::ProcedureOutput,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::procedure::rql::extract_query;

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("rql::explain_analyze"));

pub struct RqlExplainAnalyze;

impl Default for RqlExplainAnalyze {
	fn default() -> Self {
		Self::new()
	}
}

impl RqlExplainAnalyze {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for RqlExplainAnalyze {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn attaches_row_metadata(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let query = extract_query(ctx.params, "rql::explain_analyze")?;
		ctx.analyzer.analyze(ctx.tx, &query)
	}
}

impl Procedure for RqlExplainAnalyze {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(explain_analyze_columns())
	}
}
