// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_core::{
	error::diagnostic::sequence::can_not_alter_not_auto_increment,
	interface::{evaluate::TargetColumn, resolved::object::ResolvedObject},
	value::batch::empty_batch,
};
use reifydb_evaluate::{
	expression::context::EvalContext,
	stack::{SymbolTable, Variable},
};
use reifydb_rql::nodes::create::AlterSequenceNode;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, params::Params, return_error, value::Value};

use crate::vm::{exec::constant::evaluate_for_write, instruction::result::result_rows, services::Services};

pub(crate) fn alter_table_sequence(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: AlterSequenceNode,
) -> Result<Variable, ValueError> {
	let table = match plan.column.object() {
		ResolvedObject::Table(t) => t.def().clone(),
		_ => unimplemented!(),
	};

	let column = plan.column.def().clone();

	if !column.auto_increment {
		return_error!(can_not_alter_not_auto_increment(plan.column.identifier().clone()));
	}

	static EMPTY_PARAMS: LazyLock<Params> = LazyLock::new(|| Params::None);
	static EMPTY_SYMBOL_TABLE: LazyLock<SymbolTable> = LazyLock::new(SymbolTable::new);

	let statement = txn.context().statement;
	let base = EvalContext {
		params: &EMPTY_PARAMS,
		symbols: &EMPTY_SYMBOL_TABLE,
		routines: &services.routines,
		runtime_context: &services.runtime_context,
		statement: &statement,
		identity: txn.context().identity.current,
		batch: empty_batch(),
		row_count: 1,
		target: None,
		take: None,
	};
	let mut eval_ctx = base.with_eval_empty();
	eval_ctx.target = Some(TargetColumn::of_column(None, &column));
	let value = evaluate_for_write(&plan.value, &eval_ctx)?;
	services.catalog.column_sequence_set_value(txn, table.id, column.id, value.clone())?;

	result_rows(
		&["namespace", "table", "column", "value"],
		vec![vec![
			Value::Utf8(plan.sequence.namespace().name().to_string()),
			Value::Utf8(table.name),
			Value::Utf8(column.name),
			value,
		]],
	)
}
