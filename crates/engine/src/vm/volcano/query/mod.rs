// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_core::{
	error::diagnostic::{operation, query},
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		resolved::object::ResolvedObject,
	},
	sort::SortKey,
	util::budget::MemoryBudget,
	value::{batch::empty_batch, column::headers::ColumnHeaders},
};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_extension::transform::context::TransformContext;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	byte_size::ByteSize,
	error,
	error::ValueError,
	params::Params,
	reifydb_assertions,
	value::{column_view::ColumnView, identity::IdentityId, system_columns::check_user_columns},
};

use crate::vm::services::Services;

pub fn query_budget(services: &Services) -> Arc<MemoryBudget> {
	let limit = services.catalog.get_config_uint64(ConfigKey::QueryBytes);
	Arc::new(MemoryBudget::new(ByteSize::from_bytes(limit)))
}

pub(crate) fn ensure_sort_key_orderable(key: &SortKey, data: &ColumnView<'_>) -> Result<(), ValueError> {
	let ty = data.get_type();
	if ty.is_scalar() {
		Ok(())
	} else {
		Err(error!(operation::sort_key_not_orderable(key.column.clone(), ty)))
	}
}

pub(crate) fn charge_query_memory_bytes(
	budget: &MemoryBudget,
	charged: &mut usize,
	total: usize,
) -> Result<(), ValueError> {
	if total > *charged {
		let delta = (total - *charged) as u64;
		if !budget.try_charge(ByteSize::from_bytes(delta)) {
			return Err(error!(query::memory_limit_exceeded(budget.used(), budget.limit())));
		}
		*charged = total;
	}
	Ok(())
}

pub trait QueryNode: Send + Sync {
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError>;

	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError>;

	fn headers(&self) -> Option<ColumnHeaders>;
}

#[derive(Clone)]
pub struct QueryContext {
	pub services: Arc<Services>,
	pub source: Option<ResolvedObject>,
	pub batch_size: u64,
	pub params: Params,
	pub symbols: SymbolTable,
	pub identity: IdentityId,
	pub memory: Arc<MemoryBudget>,
	pub statement: StatementContext,
}

impl QueryNode for Box<dyn QueryNode> {
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		(**self).initialize(rx, ctx)
	}

	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		let result = (**self).next(rx, ctx)?;
		if let Some(ref batch) = result {
			check_user_columns(batch)?;
			reifydb_assertions! {
				reifydb_value::value::canonical::assert_canonical_floats(batch, "volcano next");
			}
		}
		Ok(result)
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		(**self).headers()
	}
}

pub fn eval_context_from_query<'a>(ctx: &'a QueryContext) -> EvalContext<'a> {
	EvalContext {
		target: None,
		batch: empty_batch(),
		row_count: 1,
		take: None,
		params: &ctx.params,
		symbols: &ctx.symbols,
		routines: &ctx.services.routines,
		runtime_context: &ctx.services.runtime_context,
		statement: &ctx.statement,
		identity: ctx.identity,
	}
}

pub fn eval_context_from_transform<'a>(ctx: &'a TransformContext<'a>, stored: &'a QueryContext) -> EvalContext<'a> {
	EvalContext {
		target: None,
		batch: empty_batch(),
		row_count: 1,
		take: None,
		params: ctx.params,
		symbols: &stored.symbols,
		routines: &stored.services.routines,
		runtime_context: ctx.runtime_context,
		statement: &ctx.statement,
		identity: stored.identity,
	}
}

#[cfg(test)]
mod tests;
