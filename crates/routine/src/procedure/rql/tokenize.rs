// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, LazyLock};

use bumpalo::Bump;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_rql_frontend::token::{token::TokenKind, tokenize};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::procedure::{named_columns, overlay_row, rql::extract_query};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("rql::tokenize"));

pub struct RqlTokenize;

impl Default for RqlTokenize {
	fn default() -> Self {
		Self::new()
	}
}

impl RqlTokenize {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for RqlTokenize {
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
		let query = extract_query(ctx.params, "rql::tokenize")?;

		let source: Arc<str> = Arc::from(query.as_str());
		let bump = Bump::new();
		let tokens = tokenize(&bump, &source)?;

		let rows = tokens
			.iter()
			.enumerate()
			.map(|(i, token)| {
				let (kind, value) = describe_token(&token.kind, token.value());
				overlay_row([
					Value::Int32(i as i32),
					Value::Int32(token.fragment.line().0 as i32),
					Value::Int32(token.fragment.column().0 as i32),
					Value::Utf8(kind),
					Value::Utf8(value),
				])
			})
			.collect();

		Ok(ProcedureOutput {
			columns: tokenize_columns(),
			rows,
		})
	}
}

impl Procedure for RqlTokenize {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(tokenize_columns())
	}
}

fn tokenize_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("idx", TypeSpec::bare(ValueType::Int32)),
		("line", TypeSpec::bare(ValueType::Int32)),
		("column", TypeSpec::bare(ValueType::Int32)),
		("kind", TypeSpec::bare(ValueType::Utf8)),
		("value", TypeSpec::bare(ValueType::Utf8)),
	])
}

fn describe_token(kind: &TokenKind, text: &str) -> (String, String) {
	match kind {
		TokenKind::EOF => ("EOF".to_string(), String::new()),
		TokenKind::Identifier => ("Identifier".to_string(), text.to_string()),
		TokenKind::Keyword(kw) => ("Keyword".to_string(), format!("{:?}", kw)),
		TokenKind::Literal(lit) => ("Literal".to_string(), format!("{:?}", lit)),
		TokenKind::Operator(op) => ("Operator".to_string(), format!("{:?}", op)),
		TokenKind::Variable => ("Variable".to_string(), text.to_string()),
		TokenKind::Separator(sep) => ("Separator".to_string(), format!("{:?}", sep)),
		TokenKind::SystemColumn => ("SystemColumn".to_string(), text.to_string()),
	}
}
