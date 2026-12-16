// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::Frame,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::interface::catalog::config::{ConfigKey, GetConfig};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::query::QueryPlan;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId, system_columns::SystemColumn},
};

use crate::vm::{
	services::Services,
	vm::Vm,
	volcano::{
		compile::compile,
		query::{Next, QueryContext, QueryNode, charge_query_memory_bytes, query_budget},
	},
};

impl<'a> Vm<'a> {
	pub(crate) fn exec_query(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		plan: &QueryPlan,
		params: &Params,
	) -> Result<(), ValueError> {
		let mut std_txn = tx.reborrow();
		let plan = plan.clone();
		let params = params.clone();
		let (layout, rows) =
			run_query_plan(services, &mut std_txn, plan, params, &mut self.symbols, self.identity)?;
		let rows = Arc::new(rows);
		let answered = Variable::rows(layout, rows);
		self.stack.push(answered);
		Ok(())
	}

	pub(crate) fn exec_query_emit(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		plan: &QueryPlan,
		params: &Params,
		result: &mut Vec<Frame>,
	) -> Result<(), ValueError> {
		let mut std_txn = tx.reborrow();
		let plan = plan.clone();
		let params = params.clone();
		let (mut node, mut context) =
			compile_query_plan(services, &mut std_txn, plan, params, &self.symbols, self.identity)?;
		let (layout, rows) = collect_rows(&mut node, &mut std_txn, &mut context)?;
		self.emit_rows(&layout, rows, services, tx, result)
	}
}

pub(crate) fn run_query_plan(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: QueryPlan,
	params: Params,
	symbols: &mut SymbolTable,
	identity: IdentityId,
) -> Result<(Arc<RowLayout>, Vec<Row>), ValueError> {
	let (mut query_node, mut context) = compile_query_plan(services, txn, plan, params, symbols, identity)?;
	collect_rows(&mut query_node, txn, &mut context)
}

fn compile_query_plan(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: QueryPlan,
	params: Params,
	symbols: &SymbolTable,
	identity: IdentityId,
) -> Result<(Box<dyn QueryNode>, QueryContext), ValueError> {
	let context = Arc::new(QueryContext {
		services: services.clone(),
		source: None,
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params,
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement: txn.context().statement,
	});

	let query_node = compile(plan, txn, context.clone())?;
	Ok((query_node, (*context).clone()))
}

fn collect_rows(
	node: &mut Box<dyn QueryNode>,
	txn: &mut Transaction<'_>,
	ctx: &mut QueryContext,
) -> Result<(Arc<RowLayout>, Vec<Row>), ValueError> {
	let time = node
		.layout()
		.columns()
		.iter()
		.position(|column| SystemColumn::from_name(&column.name) == Some(SystemColumn::Time));
	let mut timed = false;
	let mut rows = Vec::new();
	let mut held = 0usize;
	let mut charged = 0usize;
	while let Some(row) = match node.next(txn, ctx)? {
		Next::Row(row) => Some(row),
		Next::Done => None,
		Next::Pending(wait) => panic!("volcano returned pending {wait:?} without an async shell"),
	} {
		if let Some(index) = time {
			timed |= !matches!(row.value(node.layout().columns()[index].slot), Value::None { .. });
		}
		held += row.charge_size();
		rows.push(row);
		charge_query_memory_bytes(&ctx.memory, &mut charged, held)?;
	}
	let layout = match time {
		Some(index) if !timed && !rows.is_empty() => {
			let mut columns = node.layout().columns().to_vec();
			columns.remove(index);
			RowLayout::new(columns)
		}
		_ => node.layout().clone(),
	};
	Ok((Arc::new(layout), rows))
}

#[cfg(test)]
mod tests;
