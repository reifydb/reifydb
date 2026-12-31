// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, LazyLock};

use reifydb_model::error::diagnostic::engine::admin_session_required;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{RoutineError, graphql::GraphqlError},
	output::ProcedureOutput,
};
use reifydb_rql_graphql::{describe::Statement, parse::fragment::fragment_at};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::graphql::{Described, described, statement_columns, statement_rows};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("graphql::import"));

pub struct GraphqlImport;

impl Default for GraphqlImport {
	fn default() -> Self {
		Self::new()
	}
}

impl GraphqlImport {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for GraphqlImport {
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
		let Described {
			file,
			statements,
		} = described(ctx.params, "graphql::import")?;
		if matches!(ctx.tx, Transaction::Command(_) | Transaction::Query(_)) {
			let message = "importing a GraphQL file requires an admin session";
			return Err(ValueError(Box::new(admin_session_required(message))).into());
		}
		for statement in &statements {
			if let Some(error) = ctx.tx.rql(&statement.rql, Params::None).error {
				return Err(refused(file, statement, error));
			}
		}
		Ok(ProcedureOutput {
			columns: statement_columns(),
			rows: statement_rows(&statements),
		})
	}
}

impl Procedure for GraphqlImport {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(statement_columns())
	}
}

fn refused(file: &str, statement: &Statement, mut cause: ValueError) -> RoutineError {
	show_statement(&mut cause.0, &Arc::from(statement.rql.as_str()));
	RoutineError::from(GraphqlError::Refused {
		fragment: fragment_at(file, statement.pos),
		object: statement.object.clone(),
		cause: Box::new(cause),
	})
}

fn show_statement(diagnostic: &mut Diagnostic, rql: &Arc<str>) {
	if let Some(fragment) = place_in(&diagnostic.fragment, rql) {
		diagnostic.fragment = fragment;
	}
	if let Some(cause) = &mut diagnostic.cause {
		show_statement(cause, rql);
	}
}

fn place_in(fragment: &Fragment, rql: &Arc<str>) -> Option<Fragment> {
	let (line, column) = (fragment.line(), fragment.column());
	let lines_before = (line.0 as usize).checked_sub(1)?;
	let chars_before = (column.0 as usize).checked_sub(1)?;
	let line_start: usize = rql.split_inclusive('\n').take(lines_before).map(str::len).sum();
	let start = line_start + rql[line_start..].char_indices().nth(chars_before)?.0;
	let word = fragment.text();
	rql[start..].starts_with(word).then(|| Fragment::Statement {
		source: Arc::clone(rql),
		range: start as u32..(start + word.len()) as u32,
		line,
		column,
	})
}
