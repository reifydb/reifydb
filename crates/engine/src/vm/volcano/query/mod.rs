// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	error::diagnostic::query,
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		resolved::object::ResolvedObject,
	},
	internal_error,
	util::budget::MemoryBudget,
	value::batch::{combine::concat, empty_batch},
};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_routine_abi::value_call::collect_chunk;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
#[cfg(reifydb_assertions)]
use reifydb_value::value::{ordered_f32::OrderedF32, ordered_f64::OrderedF64, value_type::ValueType};
use reifydb_value::{
	byte_size::ByteSize,
	error,
	error::ValueError,
	params::Params,
	reifydb_assertions,
	value::{
		Value,
		identity::IdentityId,
		system_columns::{SystemColumn, system_column, with_system_column},
	},
};

use crate::vm::services::Services;

const RESULT_CHUNK_ROWS: u64 = 256;

pub fn query_budget(services: &Services) -> Arc<MemoryBudget> {
	let limit = services.catalog.get_config_uint64(ConfigKey::QueryBytes);
	Arc::new(MemoryBudget::new(ByteSize::from_bytes(limit)))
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
	fn layout(&self) -> &RowLayout;

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError>;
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
	fn layout(&self) -> &RowLayout {
		(**self).layout()
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		let result = (**self).next(rx, ctx)?;
		if let Some(ref row) = result {
			let layout = (**self).layout();
			if layout.is_empty() {
				return Err(internal_error!("a node emitted a row with no columns"));
			}
			reifydb_assertions! {
				assert_canonical_row(row, layout, "volcano next");
			}
		}
		Ok(result)
	}
}

#[cfg(reifydb_assertions)]
fn assert_canonical_row(row: &Row, layout: &RowLayout, boundary: &str) {
	for column in layout.columns() {
		match column.field_type.value_type.as_ref().map(ValueType::inner_type) {
			Some(ValueType::Float32) => {
				if let Some(value) = row.f32(column.slot) {
					assert!(
						value.to_bits() == OrderedF32::canonical(value).to_bits(),
						"{boundary}: column {} float {value:?} is not canonical",
						column.name
					);
				}
			}
			Some(ValueType::Float64) => {
				if let Some(value) = row.f64(column.slot) {
					assert!(
						value.to_bits() == OrderedF64::canonical(value).to_bits(),
						"{boundary}: column {} float {value:?} is not canonical",
						column.name
					);
				}
			}
			_ => {}
		}
	}
}

pub(crate) fn collect_result<'a>(
	node: &mut Box<dyn QueryNode>,
	rx: &mut Transaction<'a>,
	ctx: &mut QueryContext,
) -> Result<RecordBatch, ValueError> {
	let chunk_size = ctx.batch_size.clamp(1, RESULT_CHUNK_ROWS) as usize;
	let time_slot = node
		.layout()
		.columns()
		.iter()
		.find(|column| SystemColumn::from_name(&column.name) == Some(SystemColumn::Time))
		.map(|column| column.slot);
	let mut timed = false;
	let mut parts: Vec<RecordBatch> = Vec::new();
	let mut built = 0usize;
	let mut rows = Vec::with_capacity(chunk_size);
	let mut held = 0usize;
	let mut charged = 0usize;
	while let Some(row) = node.next(rx, ctx)? {
		if let Some(slot) = time_slot {
			timed |= !matches!(row.value(slot), Value::None { .. });
		}
		held += row.charge_size();
		rows.push(row);
		charge_query_memory_bytes(&ctx.memory, &mut charged, built + held)?;
		if rows.len() == chunk_size {
			let part = collect_chunk(node.layout(), &rows)?;
			rows.clear();
			held = 0;
			built += held_bytes(&part)?;
			parts.push(part);
			charge_query_memory_bytes(&ctx.memory, &mut charged, built)?;
		}
	}
	if !rows.is_empty() || parts.is_empty() {
		let part = collect_chunk(node.layout(), &rows)?;
		built += held_bytes(&part)?;
		parts.push(part);
		charge_query_memory_bytes(&ctx.memory, &mut charged, built)?;
	}
	let result = concat(&parts)?;
	let Some(times) = system_column(&result, SystemColumn::Time).cloned() else {
		return Ok(result);
	};
	match timed || result.num_rows() == 0 {
		true => with_system_column(result, SystemColumn::Time, times),
		false => {
			let kept: Vec<usize> = result
				.schema_ref()
				.fields()
				.iter()
				.enumerate()
				.filter(|(_, field)| field.name() != SystemColumn::Time.name())
				.map(|(index, _)| index)
				.collect();
			result.project(&kept).map_err(|error| internal_error!("result without time: {}", error))
		}
	}
}

fn held_bytes(batch: &RecordBatch) -> Result<usize, ValueError> {
	let mut bytes = 0usize;
	for column in batch.columns() {
		bytes += column
			.to_data()
			.get_slice_memory_size()
			.map_err(|error| internal_error!("result size: {}", error))?;
	}
	Ok(bytes)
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

#[cfg(test)]
mod tests;
