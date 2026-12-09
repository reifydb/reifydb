// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::LazyLock};

use reifydb_core::{expression::Expression, value::batch::empty_batch};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable, tree::row::eval_constant};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId},
};

static EMPTY_PARAMS: Params = Params::None;
static EMPTY_SYMBOL_TABLE: LazyLock<SymbolTable> = LazyLock::new(SymbolTable::new);

pub fn evaluate_operator_params(
	expressions: &[Expression],
	routines: &Routines,
	runtime_context: &RuntimeContext,
) -> Result<HashMap<String, Value>, ValueError> {
	let mut result = HashMap::new();

	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let session = EvalContext {
		params: &EMPTY_PARAMS,
		symbols: &EMPTY_SYMBOL_TABLE,
		routines,
		runtime_context,
		statement: &statement,
		identity: IdentityId::system(),
		batch: empty_batch(),
		row_count: 1,
		target: None,
		take: None,
	};
	for expr in expressions {
		if let Expression::Alias(alias_expr) = expr {
			let key = alias_expr.alias.name().to_string();

			let (_, value) = eval_constant(alias_expr.expression.as_ref(), &session)?;
			result.insert(key, value);
		}
	}

	Ok(result)
}

#[cfg(test)]
pub mod tests;
