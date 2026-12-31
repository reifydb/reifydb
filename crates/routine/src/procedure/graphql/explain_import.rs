// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::procedure::graphql::{described, statement_columns, statement_rows};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("graphql::explain_import"));

pub struct GraphqlExplainImport;

impl Default for GraphqlExplainImport {
	fn default() -> Self {
		Self::new()
	}
}

impl GraphqlExplainImport {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for GraphqlExplainImport {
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
		let statements = described(ctx.params, "graphql::explain_import")?.statements;
		Ok(ProcedureOutput {
			columns: statement_columns(),
			rows: statement_rows(&statements),
		})
	}
}

impl Procedure for GraphqlExplainImport {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(statement_columns())
	}
}
