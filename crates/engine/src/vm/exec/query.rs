// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_core::interface::catalog::config::{ConfigKey, GetConfig};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::query::QueryPlan;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, params::Params, value::identity::IdentityId};

use crate::vm::{
	services::Services,
	vm::Vm,
	volcano::{
		compile::compile,
		query::{QueryContext, collect_result, query_budget},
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
		if let Some(columns) = run_query_plan(
			services,
			&mut std_txn,
			plan.clone(),
			params.clone(),
			&mut self.symbols,
			self.identity,
		)? {
			self.stack.push(Variable::columns(columns));
		}
		Ok(())
	}
}

pub(crate) fn run_query_plan(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: QueryPlan,
	params: Params,
	symbols: &mut SymbolTable,
	identity: IdentityId,
) -> Result<Option<RecordBatch>, ValueError> {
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

	let mut query_node = compile(plan, txn, context.clone())?;
	let mut mutable_context = (*context).clone();
	Ok(Some(collect_result(&mut query_node, txn, &mut mutable_context)?))
}
