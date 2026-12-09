// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_schema::SchemaRef;
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::JoinType,
	expression::Expression,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::group::GroupId,
	metrics::instruments::counter::Counter,
	operator_with::Emit,
	row::JoinPick,
};
use reifydb_evaluate::tree::ResolvedExpr;
use reifydb_flow::{context::FlowContext, operator::source::schema_sumtypes};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		datetime::DateTime, dictionary::DictionaryId, duration::Duration, row_number::RowNumber,
		sumtype::SumTypeId, system_columns::SystemColumn,
	},
};

use super::{
	column::{JoinedColumnsBuilder, JoinedColumnsCache, SequenceColumn},
	kept::dictionary_columns,
	state::JoinSide,
	strategy::JoinStrategy,
};
use crate::{
	error::FlowAsyncError,
	operator::{
		drops::DropCounter,
		host::HostContext,
		join::forget::JoinForgetIndex,
		state::seal::check::{SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES},
	},
};

mod apply;
mod columns;
mod forget_pass;
mod host;

const CAPABILITIES: &[OperatorCapability] = OperatorCapability::STANDARD;

const JOIN_MAPPING_TAG: u8 = b'L';

const UNMATCHED_RIGHT: u64 = 0;

const FORGET_PASS_BATCH: usize = 256;

const QUEUE_SWEEP_EVERY: u64 = 1024;

type ForgetMoves = (Vec<(GroupId, RowNumber)>, Vec<(GroupId, RowNumber, DateTime)>);

fn group_by_key(keys: &[Option<Hash128>]) -> (Vec<Hash128>, HashMap<Hash128, Vec<usize>>, Vec<usize>) {
	let mut order: Vec<Hash128> = Vec::new();
	let mut groups: HashMap<Hash128, Vec<usize>> = HashMap::new();
	let mut undefined: Vec<usize> = Vec::new();
	for (row_idx, key) in keys.iter().enumerate() {
		match key {
			Some(key_hash) => {
				groups.entry(*key_hash)
					.or_insert_with(|| {
						order.push(*key_hash);
						Vec::new()
					})
					.push(row_idx);
			}
			None => undefined.push(row_idx),
		}
	}
	(order, groups, undefined)
}

fn widest(left: Option<Duration>, right: Option<Duration>) -> Option<Duration> {
	match (left, right) {
		(Some(left), Some(right)) => Some(left.max(right)),
		(left, right) => left.or(right),
	}
}

pub struct JoinSideConfig {
	pub operator: OperatorId,
	pub exprs: Vec<Expression>,
	pub schema: SchemaRef,
}

pub struct JoinOperator {
	operator: OperatorId,
	strategy: JoinStrategy,
	left_node: OperatorId,
	right_node: OperatorId,
	lowered_left_exprs: Vec<ResolvedExpr>,
	lowered_right_exprs: Vec<ResolvedExpr>,
	alias: Option<String>,
	left_schema: SchemaRef,
	right_schema: SchemaRef,
	left_system: Vec<SystemColumn>,
	output_sumtypes: HashMap<String, SumTypeId>,
	left_kept: Vec<(String, DictionaryId)>,
	right_kept: Vec<(String, DictionaryId)>,
	routines: Routines,
	runtime_context: RuntimeContext,
	statement: StatementContext,
	pub(crate) emit: Emit,
	natural: bool,
	pub(crate) pick: Option<JoinPick>,
	left_drop: Option<Duration>,
	right_drop: Option<Duration>,
	left_forget: Option<Duration>,
	right_forget: Option<Duration>,
	ctx: Arc<FlowContext>,
	forget_pass_fires: Counter,
	forget: JoinForgetIndex,
	columns: JoinedColumnsCache,
	sealed_inserts: DropCounter,
	sealed_updates: DropCounter,
	sealed_removes: DropCounter,
}

impl JoinOperator {
	pub(crate) fn ignores_right_changes(&self) -> bool {
		self.emit == Emit::Off
	}

	#[allow(clippy::too_many_arguments)]
	pub fn new(
		left: JoinSideConfig,
		right: JoinSideConfig,
		operator: OperatorId,
		join_type: JoinType,
		alias: Option<String>,
		routines: Routines,
		runtime_context: RuntimeContext,
		emit: Emit,
		natural: bool,
		pick: Option<JoinPick>,
		left_forget: Option<Duration>,
		right_forget: Option<Duration>,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		let left_node = left.operator;
		let right_node = right.operator;
		let left_exprs = left.exprs;
		let right_exprs = right.exprs;
		let left_schema = left.schema;
		let right_schema = right.schema;
		let strategy = JoinStrategy::from(join_type, pick.is_some());
		let left_kept = dictionary_columns(&left_schema)?.into_iter().collect();
		let right_kept = dictionary_columns(&right_schema)?.into_iter().collect();

		let output_sumtypes = schema_sumtypes(
			&JoinedColumnsBuilder::new(&left_schema, &right_schema, &alias, natural, SequenceColumn::Drop)
				.schema(&left_schema, &right_schema),
		)?;
		let lowered_left_exprs: Vec<ResolvedExpr> =
			left_exprs.iter().map(|e| ResolvedExpr::new(e.clone())).collect();

		let lowered_right_exprs: Vec<ResolvedExpr> =
			right_exprs.iter().map(|e| ResolvedExpr::new(e.clone())).collect();

		Ok(Self {
			operator,
			strategy,
			left_node,
			right_node,
			lowered_left_exprs,
			lowered_right_exprs,
			columns: JoinedColumnsCache::new(alias.clone(), natural, SequenceColumn::Drop),
			alias,
			left_schema,
			right_schema,
			left_system: Vec::new(),
			left_kept,
			right_kept,
			routines,
			statement: StatementContext {
				time: runtime_context.clock.now(),
			},
			runtime_context,
			emit,
			natural,
			pick,
			left_drop: left_forget,
			right_drop: right_forget,
			left_forget,
			right_forget,
			ctx,
			forget_pass_fires: Counter::new(
				"flow.operator.join.forget_pass_fires_total",
				"Join forget pass timer fires",
			),
			forget: JoinForgetIndex::default(),
			output_sumtypes,
			sealed_inserts: DropCounter::new(operator, SEALED_INSERTS),
			sealed_updates: DropCounter::new(operator, SEALED_UPDATES),
			sealed_removes: DropCounter::new(operator, SEALED_REMOVES),
		})
	}

	pub fn with_left_system(mut self, left_system: Vec<SystemColumn>) -> Self {
		self.left_system = left_system;
		self
	}

	pub fn with_drop(mut self, left: Option<Duration>, right: Option<Duration>) -> Self {
		self.left_drop = left;
		self.right_drop = right;
		self
	}

	fn drop_of(&self, side: JoinSide) -> Option<Duration> {
		match side {
			JoinSide::Left => self.left_drop,
			JoinSide::Right => self.right_drop,
		}
	}

	fn forget_of(&self, side: JoinSide) -> Option<Duration> {
		match side {
			JoinSide::Left => self.left_forget,
			JoinSide::Right => self.right_forget,
		}
	}

	fn lowered_exprs_of(&self, side: JoinSide) -> &[ResolvedExpr] {
		match side {
			JoinSide::Left => &self.lowered_left_exprs,
			JoinSide::Right => &self.lowered_right_exprs,
		}
	}

	fn widest_drop(&self) -> Option<Duration> {
		widest(self.left_drop, self.right_drop)
	}

	fn widest_forget(&self) -> Option<Duration> {
		widest(self.left_forget, self.right_forget)
	}

	fn timer_key() -> EncodedKey {
		EncodedKey::new(Vec::new())
	}

	fn side_of(tag: u8) -> Result<JoinSide, ValueError> {
		JoinSide::from_tag(tag).ok_or_else(|| {
			ValueError::from(FlowAsyncError::Decode {
				state: "join forget key",
				cause: format!("unknown join side tag {tag}"),
			})
		})
	}

	fn forget_group_of(&self, side: JoinSide, key: Option<Hash128>) -> Option<GroupId> {
		match key {
			Some(hash) => Some(GroupId::hashed(hash)),
			None if side == JoinSide::Left
				&& matches!(self.strategy, JoinStrategy::Left(_) | JoinStrategy::LatestLeft(_)) =>
			{
				Some(GroupId::UNKEYED)
			}
			None => None,
		}
	}

	fn resync_timer(&mut self, host: &mut dyn HostContext, retry: Option<DateTime>) -> Result<(), ValueError> {
		let earliest = self.forget.min(host)?;
		self.arm_forget_pass(host, earliest, retry)
	}
}

#[cfg(test)]
mod tests;
