// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::LazyLock};

use reifydb_core::{expression::Expression, value::batch::empty_batch};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable, tree::ResolvedExpr};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, column_view::ColumnView, identity::IdentityId},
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
	let exec_ctx = session.with_eval(empty_batch(), 1);

	for expr in expressions {
		if let Expression::Alias(alias_expr) = expr {
			let key = alias_expr.alias.name().to_string();

			let column = ResolvedExpr::new(alias_expr.expression.as_ref().clone(), "config")
				.evaluate(&exec_ctx)?;
			let view = ColumnView::try_from(&column)?;

			let value = if !view.is_empty() {
				view.get_value(0)
			} else {
				Value::none()
			};
			result.insert(key, value);
		}
	}

	Ok(result)
}

#[cfg(test)]
pub mod tests;
