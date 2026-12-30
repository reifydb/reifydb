// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	default,
	error::diagnostic::query,
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		resolved::object::ResolvedObject,
	},
	internal_error,
	util::budget::MemoryBudget,
};
use reifydb_rql_evaluate::{expression::context::EvalContext, memory::HeldMemory, stack::SymbolTable};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::Transaction;
#[cfg(reifydb_assertions)]
use reifydb_value::value::{ordered_f32::OrderedF32, ordered_f64::OrderedF64, value_type::ValueType};
use reifydb_value::{
	byte_size::ByteSize, error, error::ValueError, params::Params, reifydb_assertions, value::identity::IdentityId,
};

use self::io::IoSlot;
use crate::vm::{analyze::NodeStats, services::Services, volcano::returning::ReturningRows};

pub fn query_budget(services: &Services) -> Arc<MemoryBudget> {
	let limit = services.catalog.get_config_uint64(ConfigKey::QueryBytes);
	Arc::new(MemoryBudget::new(ByteSize::from_bytes(limit)))
}

pub fn held_memory(services: &Services) -> HeldMemory {
	let limit = ByteSize::from_bytes(services.catalog.get_config_uint64(ConfigKey::QueryBytes));
	HeldMemory::limited(limit.max(default::query::held_memory_limit_min()))
}

pub(crate) fn charge_query_memory_bytes(
	budget: &MemoryBudget,
	charged: &mut usize,
	total: usize,
) -> Result<(), ValueError> {
	if total > *charged {
		let delta = (total - *charged) as u64;
		if !budget.try_charge(ByteSize::from_bytes(delta)) {
			let needed = ByteSize::from_bytes(budget.used().as_bytes() + delta);
			return Err(error!(query::memory_limit_exceeded(needed, budget.limit())));
		}
		*charged = total;
	}
	Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WaitId(pub u64);

pub enum Next {
	Row(Row),
	Done,
	Pending(WaitId),
}

impl From<Option<Row>> for Next {
	fn from(row: Option<Row>) -> Self {
		match row {
			Some(row) => Next::Row(row),
			None => Next::Done,
		}
	}
}

macro_rules! pull {
	($next:expr) => {
		match $next? {
			$crate::vm::volcano::query::Next::Row(row) => Some(row),
			$crate::vm::volcano::query::Next::Done => None,
			$crate::vm::volcano::query::Next::Pending(wait) => {
				return Ok($crate::vm::volcano::query::Next::Pending(wait));
			}
		}
	};
}
pub(crate) use pull;

pub trait QueryNode: Send + Sync {
	fn layout(&self) -> &RowLayout;

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError>;

	fn describe(&self) -> (&'static str, String);

	fn children(&self) -> Vec<&dyn QueryNode>;

	fn analyzed(&self) -> Option<&NodeStats> {
		None
	}

	fn failed_in_scan(&self) -> bool {
		self.children().iter().any(|child| child.failed_in_scan())
	}
}

#[derive(Default)]
pub(crate) struct Drain {
	rows: Vec<Row>,
	charged: usize,
	total: usize,
}

impl Drain {
	pub(crate) fn fill<'a>(
		&mut self,
		node: &mut Box<dyn QueryNode>,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<WaitId>, ValueError> {
		loop {
			match node.next(rx, ctx)? {
				Next::Row(row) => {
					self.total += row.charge_size();
					charge_query_memory_bytes(&ctx.memory, &mut self.charged, self.total)?;
					self.rows.push(row);
				}
				Next::Done => return Ok(None),
				Next::Pending(wait) => return Ok(Some(wait)),
			}
		}
	}

	pub(crate) fn take(&mut self) -> Vec<Row> {
		mem::take(&mut self.rows)
	}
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
	pub io: Option<IoSlot>,
	pub returning: Option<Arc<ReturningRows>>,
}

impl QueryNode for Box<dyn QueryNode> {
	fn layout(&self) -> &RowLayout {
		(**self).layout()
	}

	#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		rx.refuse_if_stopped()?;
		let result = (**self).next(rx, ctx)?;
		if let Next::Row(ref row) = result {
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

	fn describe(&self) -> (&'static str, String) {
		(**self).describe()
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		(**self).children()
	}

	fn analyzed(&self) -> Option<&NodeStats> {
		(**self).analyzed()
	}

	fn failed_in_scan(&self) -> bool {
		(**self).failed_in_scan()
	}
}

#[cfg(reifydb_assertions)]
fn assert_canonical_row(row: &Row, layout: &RowLayout, boundary: &str) {
	for column in layout.columns() {
		match column.field_type.value_type {
			ValueType::Float32 => {
				if let Some(value) = row.f32(column.slot) {
					assert!(
						value.to_bits() == OrderedF32::canonical(value).to_bits(),
						"{boundary}: column {} float {value:?} is not canonical",
						column.name
					);
				}
			}
			ValueType::Float64 => {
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

pub fn eval_context_from_query<'a>(ctx: &'a QueryContext) -> EvalContext<'a> {
	EvalContext {
		target: None,
		take: None,
		params: &ctx.params,
		symbols: &ctx.symbols,
		routines: &ctx.services.routines,
		runtime_context: &ctx.services.runtime_context,
		statement: &ctx.statement,
		identity: ctx.identity,
	}
}

pub mod io;

#[cfg(test)]
pub(crate) mod tests;
