// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, LazyLock};

use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	analyze::explain_analyze_columns,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::rql::check_source;

const PROCEDURE: &str = "rql::explain_analyze";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new(PROCEDURE));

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
		let (query, params) = query_and_params(ctx.params)?;
		ctx.analyzer.analyze(ctx.tx, &query, params)
	}
}

impl Procedure for RqlExplainAnalyze {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(explain_analyze_columns())
	}
}

fn query_and_params(params: &Params) -> Result<(String, Params), RoutineError> {
	let args = match params {
		Params::Ordinal(args) => args.as_slice(),
		_ => &[],
	};
	let Some((first, rest)) = args.split_first() else {
		return Err(RoutineError::ProcedureArityMismatch {
			procedure: Fragment::internal(PROCEDURE),
			expected: 1,
			actual: 0,
		});
	};
	let Value::Utf8(query) = first else {
		return Err(RoutineError::ProcedureInvalidArgumentType {
			procedure: Fragment::internal(PROCEDURE),
			argument_index: 0,
			expected: vec![ValueType::Utf8],
			actual: ArgumentType::of(first),
		});
	};
	check_source(query).map_err(|reason| RoutineError::ProcedureExecutionFailed {
		procedure: Fragment::internal(PROCEDURE),
		reason,
	})?;
	Ok((query.clone(), Params::Ordinal(Arc::new(rest.to_vec()))))
}
