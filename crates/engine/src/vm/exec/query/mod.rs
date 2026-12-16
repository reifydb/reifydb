// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::Frame,
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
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
		query::{Drain, QueryContext, QueryNode, WaitId, query_budget},
	},
};

impl Vm {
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
		let input = compile_query_plan(services, &mut std_txn, plan, params, &self.symbols, self.identity)?;
		let (layout, rows) = input.collect(&mut std_txn)?;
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
	compile_query_plan(services, txn, plan, params, symbols, identity)?.collect(txn)
}

fn compile_query_plan(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: QueryPlan,
	params: Params,
	symbols: &SymbolTable,
	identity: IdentityId,
) -> Result<QueryInput, ValueError> {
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
	Ok(QueryInput::new(query_node, (*context).clone()))
}

pub(crate) struct QueryInput {
	node: Box<dyn QueryNode>,
	ctx: QueryContext,
	drain: Drain,
}

impl QueryInput {
	pub(crate) fn new(node: Box<dyn QueryNode>, ctx: QueryContext) -> Self {
		Self {
			node,
			ctx,
			drain: Drain::default(),
		}
	}

	pub(crate) fn fill(&mut self, txn: &mut Transaction<'_>) -> Result<Option<WaitId>, ValueError> {
		self.drain.fill(&mut self.node, txn, &mut self.ctx)
	}

	pub(crate) fn finish(mut self) -> (Arc<RowLayout>, Vec<Row>) {
		let rows = self.drain.take();
		let columns = self.node.layout().columns();
		let time = columns
			.iter()
			.position(|column| SystemColumn::from_name(&column.name) == Some(SystemColumn::Time));
		let layout = match time {
			Some(index) if !rows.is_empty() && !has_time(&rows, columns[index].slot) => {
				let mut columns = columns.to_vec();
				columns.remove(index);
				RowLayout::new(columns)
			}
			_ => self.node.layout().clone(),
		};
		(Arc::new(layout), rows)
	}

	pub(crate) fn collect(mut self, txn: &mut Transaction<'_>) -> Result<(Arc<RowLayout>, Vec<Row>), ValueError> {
		if let Some(wait) = self.fill(txn)? {
			panic!("volcano returned pending {wait:?} without an async shell");
		}
		Ok(self.finish())
	}
}

fn has_time(rows: &[Row], slot: RowSlot) -> bool {
	rows.iter().any(|row| !matches!(row.value(slot), Value::None { .. }))
}

#[cfg(test)]
mod tests;
