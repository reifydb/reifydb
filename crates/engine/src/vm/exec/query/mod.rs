// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::ResultSet,
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
};
use reifydb_model::interface::catalog::config::{ConfigKey, GetConfig};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::query::QueryPlan;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId, system_columns::SystemColumn},
};

#[cfg(test)]
use crate::vm::volcano::query::tests::pending::pausing;
use crate::vm::{
	services::Services,
	vm::{
		Vm,
		suspend::{QueryThen, Suspended},
	},
	volcano::{
		compile::compile,
		query::{Drain, QueryContext, QueryNode, WaitId, io::IoSlot, query_budget},
	},
};

impl Vm {
	pub(crate) fn exec_query(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		plan: &QueryPlan,
		params: &Params,
		then: QueryThen,
	) -> Result<Suspended, ValueError> {
		let mut std_txn = tx.reborrow();
		let plan = plan.clone();
		let params = params.clone();
		let input = compile_query_plan(
			services,
			&mut std_txn,
			plan,
			params,
			&self.symbols,
			self.identity,
			self.io.clone(),
		)?;
		Ok(Suspended::Query {
			input,
			then,
		})
	}

	pub(crate) fn finish_query(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		input: QueryInput,
		then: QueryThen,
		result: &mut Vec<ResultSet>,
	) -> Result<(), ValueError> {
		let (layout, rows) = input.finish();
		match then {
			QueryThen::Push => {
				self.stack.push(Variable::rows(layout, Arc::new(rows)));
				Ok(())
			}
			QueryThen::RowScalar => {
				self.stack.push(Variable::rows(layout, Arc::new(rows)));
				self.replace_with_row_scalar()
			}
			QueryThen::Emit => self.emit_rows(&layout, rows, services, tx, result),
		}
	}
}

fn compile_query_plan(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: QueryPlan,
	params: Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	io: Option<IoSlot>,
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
		io,
		returning: None,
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
		#[cfg(test)]
		let node = pausing(node);
		Self {
			node,
			ctx,
			drain: Drain::default(),
		}
	}

	pub(crate) fn fill(&mut self, txn: &mut Transaction<'_>) -> Result<Option<WaitId>, ValueError> {
		self.drain.fill(&mut self.node, txn, &mut self.ctx)
	}

	pub(crate) fn failed_in_scan(&self) -> bool {
		self.node.failed_in_scan()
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
}

fn has_time(rows: &[Row], slot: RowSlot) -> bool {
	rows.iter().any(|row| !matches!(row.value(slot), Value::None { .. }))
}

#[cfg(test)]
mod tests;
