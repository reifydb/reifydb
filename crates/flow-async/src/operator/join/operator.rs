// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	slice::from_ref,
	sync::Arc,
};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, SchemaRef};
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::JoinType,
	error::diagnostic::operation::{join_key_unkeyable, natural_join_no_shared_column},
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	key::{
		operator::{keyspace::join::JoinRowMappingKey, state::GroupId},
		typed::direction::{Asc, Desc},
	},
	metrics::{heap::OperatorSample, instruments::counter::Counter},
	operator_with::Emit,
	row::JoinPick,
	state::timer::TimerKind,
	value::{
		batch::{empty_batch, filter},
		column::{factory::none, key::value_key_hashes},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, lower::LoweredExpr};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::source::{decode_dictionary_columns_except, mark_diffs, schema_sumtypes},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	util::hash::Hash128,
	value::{
		column_view::ColumnView,
		datetime::DateTime,
		dictionary::DictionaryId,
		duration::Duration,
		row_number::RowNumber,
		sumtype::SumTypeId,
		system_columns::{require_row_numbers, resolve_column},
		value_type::ValueType,
	},
};
use tracing::instrument;

use super::{
	column::{JoinedColumnsBuilder, JoinedColumnsCache, SequenceColumn},
	kept::dictionary_columns,
	published::PublishedLedger,
	state::{JoinSide, JoinState},
	strategy::{JoinContext, JoinStrategy, UpdateKeys, hash::JoinRows},
};
use crate::{
	error::FlowAsyncError,
	operator::{
		HostOperator, InputOrder, TimedOutput,
		drops::{DropCounter, seal_drops},
		host::HostContext,
		join::{Emitted, Identity, forget::JoinForgetIndex},
		row_times,
		state::{
			forget_pass::{StoreForgetter, drain, drain_group, enqueue, queue_key, queued},
			seal::{
				check::{
					SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES, first_admitted_once, kept_from,
				},
				ledger::{FiredAt, SealLedger},
				rule::SealRule,
			},
		},
	},
	timer::Timer,
	transaction::join_forget::{DueStart, JoinDueEntry, join_forget_range},
};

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

#[cfg(test)]
mod group_by_key_tests {
	use super::*;

	fn h(v: u128) -> Hash128 {
		Hash128(v)
	}

	#[test]
	fn groups_duplicate_keys_and_preserves_first_occurrence_order() {
		// Latest reuses the left row's number, so a first-occurrence order is what keeps output
		// identity stable; every input index must land in exactly one group.
		let keys = vec![Some(h(0xA)), Some(h(0xB)), Some(h(0xA)), Some(h(0xC)), Some(h(0xB))];
		let (order, groups, undefined) = group_by_key(&keys);

		assert_eq!(order, vec![h(0xA), h(0xB), h(0xC)], "keys must appear in first-occurrence order");
		assert_eq!(groups[&h(0xA)], vec![0, 2], "indices within a group keep input order");
		assert_eq!(groups[&h(0xB)], vec![1, 4]);
		assert_eq!(groups[&h(0xC)], vec![3]);
		assert!(undefined.is_empty());

		let regrouped: usize = order.iter().map(|k| groups[k].len()).sum();
		assert_eq!(regrouped, 5, "every defined row is grouped exactly once");
	}

	#[test]
	fn routes_none_keys_to_undefined_without_grouping_them() {
		// None-key rows take the per-row undefined path (they never probe); they must not create a
		// group keyed by some sentinel hash, or an undefined row would be mis-joined.
		let keys = vec![None, Some(h(0xA)), None, Some(h(0xA))];
		let (order, groups, undefined) = group_by_key(&keys);

		assert_eq!(order, vec![h(0xA)]);
		assert_eq!(groups[&h(0xA)], vec![1, 3]);
		assert_eq!(undefined, vec![0, 2], "none-key rows are collected in input order, separately");
	}

	#[test]
	fn empty_input_yields_empty_partitions() {
		let (order, groups, undefined) = group_by_key(&[]);
		assert!(order.is_empty());
		assert!(groups.is_empty());
		assert!(undefined.is_empty());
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
	lowered_left_exprs: Vec<LoweredExpr>,
	lowered_right_exprs: Vec<LoweredExpr>,
	alias: Option<String>,
	left_schema: SchemaRef,
	right_schema: SchemaRef,
	output_sumtypes: HashMap<String, SumTypeId>,
	left_kept: Vec<(String, DictionaryId)>,
	right_kept: Vec<(String, DictionaryId)>,
	routines: Routines,
	runtime_context: RuntimeContext,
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
		let lowered_left_exprs: Vec<LoweredExpr> =
			left_exprs.iter().map(|e| LoweredExpr::new(e.clone(), "join_key")).collect();

		let lowered_right_exprs: Vec<LoweredExpr> =
			right_exprs.iter().map(|e| LoweredExpr::new(e.clone(), "join_key")).collect();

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
			left_kept,
			right_kept,
			routines,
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

	fn lowered_exprs_of(&self, side: JoinSide) -> &[LoweredExpr] {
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

	#[instrument(name = "flow::join::forget_pass", level = "debug", skip_all, fields(
		outcome = if earliest.is_none() && retry.is_none() { "disarmed" } else { "armed" }
	))]
	fn arm_forget_pass(
		&mut self,
		host: &mut dyn HostContext,
		earliest: Option<DateTime>,
		retry: Option<DateTime>,
	) -> Result<(), ValueError> {
		let next = match (earliest, retry) {
			(Some(earliest), Some(retry)) => Some(earliest.min(retry)),
			(earliest, retry) => earliest.or(retry),
		};
		match next {
			Some(at) => host.arm_timer(at, TimerKind::ForgetPass, &Self::timer_key()),
			None => host.disarm_timer_by_key(TimerKind::ForgetPass, &Self::timer_key()),
		}
	}

	fn move_join_forgets(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		cleared: &[(GroupId, RowNumber)],
		armed: &[(GroupId, RowNumber, DateTime)],
	) -> Result<(), ValueError> {
		let Some(forget) = self.forget_of(side) else {
			return Ok(());
		};
		if cleared.is_empty() && armed.is_empty() {
			return Ok(());
		}
		let rule = SealRule::of(forget);

		for at in host.join_forget_clear(side.tag(), cleared)?.into_iter().flatten() {
			self.forget.cleared(at);
		}

		let mut sealed = Vec::with_capacity(armed.len());
		for &(group, row_number, at) in armed {
			let at = rule.seal_instant(at).at();
			host.state_remove(from_ref(&queue_key(group)))?;
			sealed.push((group, row_number, at));
		}
		host.join_forget_arm(side.tag(), &sealed)?;
		for &(.., at) in &sealed {
			self.forget.armed(at);
		}

		self.resync_timer(host, None)
	}

	fn arm_batch(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		columns: &RecordBatch,
		keys: &[Option<Hash128>],
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		let times = row_times(columns)?;
		let row_numbers = require_row_numbers(columns)?;
		let mut armed = Vec::with_capacity(keys.len());
		for (row_idx, key) in keys.iter().enumerate() {
			let (Some(group), Some(at)) =
				(self.forget_group_of(side, *key), times.get(row_idx).copied().flatten())
			else {
				continue;
			};
			armed.push((group, row_numbers[row_idx], at));
		}
		self.move_join_forgets(host, side, &[], &armed)
	}

	fn clear_batch(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		columns: &RecordBatch,
		keys: &[Option<Hash128>],
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		let row_numbers = require_row_numbers(columns)?;
		let mut cleared = Vec::with_capacity(keys.len());
		for (row_idx, key) in keys.iter().enumerate() {
			let Some(group) = self.forget_group_of(side, *key) else {
				continue;
			};
			cleared.push((group, row_numbers[row_idx]));
		}
		self.move_join_forgets(host, side, &cleared, &[])
	}

	fn drop_sealed(
		&self,
		host: &mut dyn HostContext,
		admitted: &mut (Option<DateTime>, Option<DateTime>),
		side: JoinSide,
		pre: Option<RecordBatch>,
		post: RecordBatch,
		drops: &DropCounter,
	) -> Result<(Option<RecordBatch>, RecordBatch), ValueError> {
		let Some(drop_span) = self.drop_of(side) else {
			return Ok((pre, post));
		};
		let admitted = match side {
			JoinSide::Left => &mut admitted.0,
			JoinSide::Right => &mut admitted.1,
		};
		let kept = kept_from(first_admitted_once(admitted, host, drop_span)?, &post)?;
		if kept.dropped == 0 {
			return Ok((pre, post));
		}
		drops.note(kept.dropped);
		let pre = pre.map(|pre| filter(&pre, kept.mask.values())).transpose()?;
		Ok((pre, filter(&post, kept.mask.values())?))
	}

	#[allow(clippy::too_many_arguments)]
	fn row_join_forget(
		&self,
		side: JoinSide,
		(pre, post): (&RecordBatch, &RecordBatch),
		post_times: &[Option<DateTime>],
		row_idx: usize,
		keys: (Option<Hash128>, Option<Hash128>),
		moves: &mut ForgetMoves,
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		if let Some(group) = self.forget_group_of(side, keys.0) {
			moves.0.push((group, require_row_numbers(pre)?[row_idx]));
		}
		if let (Some(group), Some(at)) =
			(self.forget_group_of(side, keys.1), post_times.get(row_idx).copied().flatten())
		{
			moves.1.push((group, require_row_numbers(post)?[row_idx], at));
		}
		Ok(())
	}

	fn free_due_left_row(
		&self,
		host: &mut dyn HostContext,
		state: &JoinState,
		entry: &JoinDueEntry,
	) -> Result<(), ValueError> {
		let group = entry.group;
		let row_number = entry.row_number;
		if self.ignores_right_changes() {
			let ledger = self.published_ledger();
			ledger.release_all(host, group, row_number)?;
			ledger.flush(host)?;
		}
		self.cleanup_left_row_joins(host, row_number.0)?;
		state.left.remove_row_in(host, group, from_ref(&row_number))
	}

	fn free_due_right_row(
		&self,
		host: &mut dyn HostContext,
		state: &JoinState,
		entry: &JoinDueEntry,
		left_numbers: &[RowNumber],
	) -> Result<(), ValueError> {
		let group = entry.group;
		let row_number = entry.row_number;
		if self.ignores_right_changes()
			&& let Some(content) = state.right.get_row_in(host, group, row_number)?
		{
			let ledger = self.published_ledger();
			ledger.stash(host, group, row_number, &content)?;
			ledger.flush(host)?;
		}
		let composites: Vec<JoinRowMappingKey> = match self.strategy {
			JoinStrategy::LatestLeft(_) | JoinStrategy::LatestInner(_) => Vec::new(),
			JoinStrategy::Left(_) | JoinStrategy::Inner(_) => left_numbers
				.iter()
				.map(|left_number| Self::make_composite_key(*left_number, row_number))
				.collect(),
		};
		host.remove_join_row_numbers(&composites)?;
		state.right.remove_row_in(host, group, from_ref(&row_number))
	}

	fn free_due_join_rows(&mut self, host: &mut dyn HostContext, fired: FiredAt) -> Result<(), ValueError> {
		let Some(span) = self.widest_forget() else {
			return Ok(());
		};
		let retry = fired.at().saturating_add(span);

		self.forget_pass_fires.inc();
		let mut stalled = false;
		if (self.forget_pass_fires.get() as u64).is_multiple_of(QUEUE_SWEEP_EVERY) {
			let drained = drain(host, &mut StoreForgetter, FORGET_PASS_BATCH)?;
			stalled = if drained.more {
				!queued(host, FORGET_PASS_BATCH)?.groups.is_empty()
			} else {
				!drained.still_queued.is_empty()
			};
		}

		let state = JoinState::new();
		let mut emptied: Vec<GroupId> = Vec::new();
		let mut seen: HashSet<GroupId> = HashSet::new();
		let mut start = match self.forget.min(host)? {
			Some(earliest) => DueStart::From(earliest),
			None => DueStart::Bottom,
		};
		let earliest = loop {
			let page = host.join_due_page(fired.at(), FORGET_PASS_BATCH, &start)?;
			if page.due.is_empty() {
				break page.next;
			}
			let mut order: Vec<GroupId> = Vec::new();
			let mut by_group: HashMap<GroupId, Vec<(JoinSide, JoinDueEntry)>> = HashMap::new();
			for entry in &page.due {
				let side = Self::side_of(entry.side)?;
				by_group.entry(entry.group)
					.or_insert_with(|| {
						order.push(entry.group);
						Vec::new()
					})
					.push((side, *entry));
			}
			for group in &order {
				let rows = &by_group[group];
				for (_, entry) in rows.iter().filter(|(side, _)| *side == JoinSide::Left) {
					self.free_due_left_row(host, &state, entry)?;
				}
				if rows.iter().any(|(side, _)| *side == JoinSide::Right) {
					let left_numbers = state.left.row_numbers_in(host, *group)?;
					for (_, entry) in rows.iter().filter(|(side, _)| *side == JoinSide::Right) {
						self.free_due_right_row(host, &state, entry, &left_numbers)?;
					}
				}
				if seen.insert(*group) {
					emptied.push(*group);
				}
			}
			host.join_forget_free(&page.due)?;
			if !page.more {
				break page.next;
			}
			start = match page.resume {
				Some(cursor) => DueStart::After(cursor),
				None => break page.next,
			};
		};

		for group in emptied {
			if host.state_last(join_forget_range(group))?.is_some()
				|| state.left.holds_rows(host, group)?
				|| state.right.holds_rows(host, group)?
			{
				continue;
			}
			enqueue(host, &[group])?;
			let drained = drain_group(host, group, &mut StoreForgetter, FORGET_PASS_BATCH)?;
			stalled |= drained.still_queued;
		}

		reifydb_assertions! {
			let scanned = host.join_forget_min()?;
			assert!(
				scanned == earliest,
				"the drain read {earliest:?} as the first instant past {fired:?}, but the index now \
				 holds {scanned:?}; arming the forget pass timer on a stale read leaves a row \
				 unforgotten until the next fire"
			);
		}
		self.forget.settle(earliest);
		self.resync_timer(host, stalled.then_some(retry))
	}

	pub(crate) fn published_ledger(&self) -> PublishedLedger {
		PublishedLedger::new()
	}

	#[instrument(name = "flow::operator::join::compute_keys", level = "trace", skip_all, fields(rows = columns.num_rows()))]
	pub(crate) fn compute_join_keys(
		&self,
		columns: &RecordBatch,
		lowered_exprs: &[LoweredExpr],
	) -> Result<Vec<Option<Hash128>>, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		let session = EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			identity: self.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let exec_ctx = session.with_eval(columns.clone(), row_count);

		let mut expr_columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(lowered_exprs.len());
		for lowered_expr in lowered_exprs.iter() {
			let col = if let Some(col_name) = lowered_expr.access_column_name() {
				match resolve_column(columns, col_name) {
					Some(index) => (
						columns.schema_ref().fields()[index].clone(),
						columns.column(index).clone(),
					),
					None => none(col_name, row_count),
				}
			} else {
				lowered_expr.evaluate(&exec_ctx)?
			};
			expr_columns.push(col);
		}

		let expr_views: Vec<ColumnView> =
			expr_columns.iter().map(ColumnView::try_from).collect::<Result<_, ValueError>>()?;
		for (view, (field, _)) in expr_views.iter().zip(&expr_columns) {
			let ty = view.get_type();
			if matches!(ty.inner_type(), ValueType::Digest { .. }) {
				return Err(error!(join_key_unkeyable(Fragment::internal(field.name()), ty)));
			}
		}

		value_key_hashes(&expr_views, row_count)
	}

	pub(crate) fn unmatched_left_columns(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_idx: usize,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_row_number = require_row_numbers(left)?[left_idx];

		let (row_numbers, fresh, existing) =
			self.identities(host, &[Self::unmatched_left_key(left_row_number)], identity)?;
		if fresh.is_empty() && existing.is_empty() {
			return Ok(Emitted::empty());
		}

		let builder = self.columns.builder(left.schema_ref(), &self.right_schema);
		let built = builder.unmatched_left(&row_numbers[..1], left, &[left_idx], &self.right_schema)?;
		Self::split(built, &fresh, &existing)
	}

	fn identities(
		&self,
		host: &mut dyn HostContext,
		keys: &[JoinRowMappingKey],
		identity: Identity<'_>,
	) -> Result<(Vec<RowNumber>, Vec<usize>, Vec<usize>), ValueError> {
		match identity {
			Identity::Carried(supplied) => {
				let (fresh, existing) = (0..keys.len()).partition(|index| supplied[*index].1);
				Ok((supplied.iter().map(|(number, _)| *number).collect(), fresh, existing))
			}
			Identity::Mint => {
				let minted = host.get_or_create_join_row_numbers(keys)?;
				let (fresh, existing) = (0..keys.len()).partition(|index| minted[*index].1);
				Ok((minted.iter().map(|(number, _)| *number).collect(), fresh, existing))
			}
			Identity::Existing | Identity::Consume => {
				let resolved = host.get_join_row_numbers(keys)?;
				let existing: Vec<usize> = resolved
					.iter()
					.enumerate()
					.filter_map(|(index, number)| number.map(|_| index))
					.collect();
				if identity == Identity::Consume {
					let consumed: Vec<JoinRowMappingKey> =
						existing.iter().map(|index| keys[*index]).collect();
					host.remove_join_row_numbers(&consumed)?;
				}
				Ok((
					resolved.into_iter().map(|number| number.unwrap_or(RowNumber(0))).collect(),
					Vec::new(),
					existing,
				))
			}
		}
	}

	fn split(built: RecordBatch, fresh: &[usize], existing: &[usize]) -> Result<Emitted, ValueError> {
		Ok(Emitted {
			fresh: JoinedColumnsBuilder::retain_rows(&built, fresh)?,
			existing: JoinedColumnsBuilder::retain_rows(&built, existing)?,
		})
	}

	pub(crate) fn unmatched_left_columns_batch(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}

		let left_numbers = require_row_numbers(left)?;
		let composite_keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), &self.right_schema);
		let built = builder.unmatched_left(&row_numbers, left, left_indices, &self.right_schema)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn cleanup_left_row_joins(
		&self,
		host: &mut dyn HostContext,
		left_number: u64,
	) -> Result<(), ValueError> {
		host.remove_join_row_numbers_for_left(JOIN_MAPPING_TAG, left_number)
	}

	fn make_composite_key(left_num: RowNumber, right_num: RowNumber) -> JoinRowMappingKey {
		JoinRowMappingKey {
			tag: Asc(JOIN_MAPPING_TAG),
			left: Desc(left_num.0),
			right: Desc(right_num.0),
		}
	}

	fn unmatched_left_key(left_num: RowNumber) -> JoinRowMappingKey {
		JoinRowMappingKey {
			tag: Asc(JOIN_MAPPING_TAG),
			left: Desc(left_num.0),
			right: Desc(UNMATCHED_RIGHT),
		}
	}

	pub(crate) fn join_columns_one_to_many(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_idx: usize,
		right: &RecordBatch,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let right_count = right.num_rows();
		if right_count == 0 {
			return Ok(Emitted::empty());
		}

		let left_row_number = require_row_numbers(left)?[left_idx];
		let right_numbers = require_row_numbers(right)?;

		let composite_keys: Vec<JoinRowMappingKey> = (0..right_count)
			.map(|right_idx| {
				let right_row_number = right_numbers[right_idx];
				Self::make_composite_key(left_row_number, right_row_number)
			})
			.collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), right.schema_ref());
		let built = builder.join_one_to_many(&row_numbers, left, left_idx, right)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn join_columns_many_to_one(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		right: &RecordBatch,
		right_idx: usize,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_count = left.num_rows();
		if left_count == 0 {
			return Ok(Emitted::empty());
		}

		let right_row_number = require_row_numbers(right)?[right_idx];
		let left_numbers = require_row_numbers(left)?;

		let composite_keys: Vec<JoinRowMappingKey> = (0..left_count)
			.map(|left_idx| {
				let left_row_number = left_numbers[left_idx];
				Self::make_composite_key(left_row_number, right_row_number)
			})
			.collect();

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), right.schema_ref());
		let built = builder.join_many_to_one(&row_numbers, left, right, right_idx)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn join_columns_cartesian(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		right: &RecordBatch,
		right_indices: &[usize],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		let left_count = left_indices.len();
		let right_count = right_indices.len();
		if left_count == 0 || right_count == 0 {
			return Ok(Emitted::empty());
		}

		let total_results = left_count * right_count;
		let mut composite_keys = Vec::with_capacity(total_results);

		let left_numbers = require_row_numbers(left)?;
		let right_numbers = require_row_numbers(right)?;
		for &left_idx in left_indices {
			let left_row_number = left_numbers[left_idx];
			for &right_idx in right_indices {
				let right_row_number = right_numbers[right_idx];
				composite_keys.push(Self::make_composite_key(left_row_number, right_row_number));
			}
		}

		let (row_numbers, fresh, existing) = self.identities(host, &composite_keys, identity)?;

		let builder = self.columns.builder(left.schema_ref(), right.schema_ref());
		let built = builder.join_cartesian(&row_numbers, left, left_indices, right, right_indices)?;
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn pick(&self) -> &JoinPick {
		self.pick.as_ref().expect("a latest strategy runs only when the join carries a pick")
	}

	pub(crate) fn join_left_with_slot(
		&self,
		left: &RecordBatch,
		left_indices: &[usize],
		slot: &RecordBatch,
		row_numbers: &[RowNumber],
	) -> Result<RecordBatch, ValueError> {
		let builder = self.columns.builder(left.schema_ref(), slot.schema_ref());
		builder.join_cartesian(row_numbers, left, left_indices, slot, &[0])
	}

	pub(crate) fn unmatched_left_latest(
		&self,
		left: &RecordBatch,
		left_indices: &[usize],
		row_numbers: &[RowNumber],
	) -> Result<RecordBatch, ValueError> {
		let builder = self.columns.builder(left.schema_ref(), &self.right_schema);
		builder.unmatched_left(row_numbers, left, left_indices, &self.right_schema)
	}

	pub(crate) fn latest_columns_slots(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		slots: &RecordBatch,
		slot_of_row: &[Option<usize>],
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}
		let left_numbers = require_row_numbers(left)?;
		let keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();
		let (row_numbers, fresh, existing) = self.identities(host, &keys, identity)?;
		let built = match slot_of_row.iter().any(Option::is_some) {
			true => self.columns.builder(left.schema_ref(), slots.schema_ref()).join_slots(
				&row_numbers,
				left,
				left_indices,
				slots,
				slot_of_row,
			)?,
			false => self.columns.builder(left.schema_ref(), &self.right_schema).unmatched_left(
				&row_numbers,
				left,
				left_indices,
				&self.right_schema,
			)?,
		};
		Self::split(built, &fresh, &existing)
	}

	pub(crate) fn latest_columns(
		&self,
		host: &mut dyn HostContext,
		left: &RecordBatch,
		left_indices: &[usize],
		slot: Option<&RecordBatch>,
		identity: Identity<'_>,
	) -> Result<Emitted, ValueError> {
		if left_indices.is_empty() {
			return Ok(Emitted::empty());
		}
		let left_numbers = require_row_numbers(left)?;
		let keys: Vec<JoinRowMappingKey> =
			left_indices.iter().map(|&idx| Self::unmatched_left_key(left_numbers[idx])).collect();
		let (row_numbers, fresh, existing) = self.identities(host, &keys, identity)?;
		let built =
			match slot {
				Some(slot) => self
					.columns
					.builder(left.schema_ref(), slot.schema_ref())
					.join_cartesian(&row_numbers, left, left_indices, slot, &[0])?,
				None => self.columns.builder(left.schema_ref(), &self.right_schema).unmatched_left(
					&row_numbers,
					left,
					left_indices,
					&self.right_schema,
				)?,
			};
		Self::split(built, &fresh, &existing)
	}

	fn entry(
		&self,
		host: &mut dyn HostContext,
		side: JoinSide,
		mut columns: RecordBatch,
	) -> Result<RecordBatch, ValueError> {
		let kept = match side {
			JoinSide::Left => &self.left_kept,
			JoinSide::Right => &self.right_kept,
		};
		decode_dictionary_columns_except(&mut columns, host, kept)?;
		Ok(columns)
	}

	fn determine_side_from_origin(&self, origin: &ChangeOrigin) -> Option<JoinSide> {
		match origin {
			ChangeOrigin::Flow(from_node) => {
				if *from_node == self.left_node {
					Some(JoinSide::Left)
				} else if *from_node == self.right_node {
					Some(JoinSide::Right)
				} else {
					None
				}
			}
			_ => None,
		}
	}
}

impl HostOperator for JoinOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(seal_drops(
			self.widest_drop().is_some(),
			&self.sealed_inserts,
			&self.sealed_updates,
			&self.sealed_removes,
		)))
	}

	fn input_order(&self) -> InputOrder {
		InputOrder::Reversed
	}

	fn output_schema(&self) -> Option<SchemaRef> {
		let builder = JoinedColumnsBuilder::new(
			&self.left_schema,
			&self.right_schema,
			&self.alias,
			self.natural,
			SequenceColumn::Drop,
		);
		Some(builder.schema(&self.left_schema, &self.right_schema))
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		if let ChangeOrigin::Flow(from_node) = &change.origin
			&& *from_node == self.operator
		{
			return Ok(Change::from_flow(self.operator, change.version, Vec::new(), DateTime::default()));
		}

		if self.natural && self.lowered_left_exprs.is_empty() {
			return Err(error!(natural_join_no_shared_column(
				Fragment::None,
				"the left input",
				self.alias.as_deref().unwrap_or("the right input")
			)));
		}

		let mut state = JoinState::new();
		let mut result = Vec::with_capacity(change.diffs.len() * 2);

		let version = change.version;
		let parent_origin = change.origin.clone();
		let coalesces = self.strategy.coalesces_right_replace(self.ignores_right_changes());
		let mut diffs = change.diffs.into_iter().peekable();
		let mut admitted = (None, None);
		while let Some(diff) = diffs.next() {
			let diff_origin = diff.origin().cloned().unwrap_or_else(|| parent_origin.clone());
			let side = self.determine_side_from_origin(&diff_origin).ok_or_else(|| {
				ValueError::from(FlowGraphError::UnknownDiffOrigin {
					operator: "Join",
					origin: None,
				})
			})?;
			let replaces = coalesces
				&& side == JoinSide::Right && matches!(diff, Diff::Remove { .. })
				&& diffs.peek().is_some_and(|next| {
					matches!(next, Diff::Insert { .. })
						&& self.determine_side_from_origin(
							&next.origin()
								.cloned()
								.unwrap_or_else(|| parent_origin.clone()),
						) == Some(JoinSide::Right)
				});
			if replaces {
				let (
					Diff::Remove {
						pre,
						..
					},
					Some(Diff::Insert {
						post,
						..
					}),
				) = (diff, diffs.next())
				else {
					return internal_err!("join right replace lost its remove and insert pair");
				};
				let pre = self.entry(host, side, pre)?;
				let post = self.entry(host, side, post)?;
				let (_, post) =
					self.drop_sealed(host, &mut admitted, side, None, post, &self.sealed_inserts)?;
				self.apply_join_replace(host, &pre, &post, &mut state, &mut result)?;
				continue;
			}
			match diff {
				Diff::Insert {
					post,
					..
				} => {
					let post = self.entry(host, side, post)?;
					let (_, post) = self.drop_sealed(
						host,
						&mut admitted,
						side,
						None,
						post,
						&self.sealed_inserts,
					)?;
					if post.num_rows() > 0 {
						self.apply_join_insert(host, &post, side, &mut state, &mut result)?
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					let pre = self.entry(host, side, pre)?;
					let (_, pre) = self.drop_sealed(
						host,
						&mut admitted,
						side,
						None,
						pre,
						&self.sealed_removes,
					)?;
					if pre.num_rows() > 0 {
						self.apply_join_remove(host, &pre, side, &mut state, &mut result)?
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					let (pre, post) = (self.entry(host, side, pre)?, self.entry(host, side, post)?);
					let (pre, post) = self.drop_sealed(
						host,
						&mut admitted,
						side,
						Some(pre),
						post,
						&self.sealed_updates,
					)?;
					if let Some(pre) = pre
						&& post.num_rows() > 0
					{
						self.apply_join_update(
							host,
							&pre,
							&post,
							side,
							&mut state,
							&mut result,
						)?
					}
				}
			}
		}

		mark_diffs(&mut result, &self.output_sumtypes)?;
		Ok(Change::from_flow(self.operator, version, result, change.changed_at))
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind == TimerKind::ForgetPass {
			SealLedger::advance(host, FiredAt::of(&timer))?;
			self.free_due_join_rows(host, FiredAt::of(&timer))?;
		}
		Ok(None)
	}

	fn seal_span(&self) -> Option<Duration> {
		self.widest_drop()
	}
}

impl JoinOperator {
	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::insert", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_join_insert(
		&mut self,
		host: &mut dyn HostContext,
		post: &RecordBatch,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let keys = self.compute_join_keys(post, self.lowered_exprs_of(side))?;

		let (order, groups, undefined) = group_by_key(&keys);
		let mut rows = JoinRows::new(post, side, host.batch_time());

		for key_hash in &order {
			let indices = &groups[key_hash];
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_insert(host, post, indices, key_hash, &mut ctx)?);
		}

		for row_idx in undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_insert_undefined(host, post, row_idx, &mut ctx)?);
		}

		self.arm_batch(host, side, post, &keys)
	}

	#[instrument(name = "flow::operator::join::replace", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_join_replace(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let side = JoinSide::Right;
		let pre_keys = self.compute_join_keys(pre, self.lowered_exprs_of(side))?;
		let post_keys = self.compute_join_keys(post, self.lowered_exprs_of(side))?;
		let (pre_order, pre_groups, pre_undefined) = group_by_key(&pre_keys);
		let (post_order, post_groups, post_undefined) = group_by_key(&post_keys);
		let mut pre_rows = JoinRows::new(pre, side, host.batch_time());
		let mut post_rows = JoinRows::new(post, side, host.batch_time());

		let mut replaces = Vec::new();
		for key_hash in &pre_order {
			let pre_indices = &pre_groups[key_hash];
			match post_groups.get(key_hash) {
				Some(indices) => replaces.push((*key_hash, pre_indices.clone(), indices.clone())),
				None => {
					let mut ctx = JoinContext {
						side,
						state,
						operator: self,
						rows: &mut pre_rows,
					};
					result.extend(self.strategy.handle_remove(
						host,
						pre,
						pre_indices,
						key_hash,
						&mut ctx,
					)?);
				}
			}
		}
		for row_idx in pre_undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut pre_rows,
			};
			result.extend(self.strategy.handle_remove_undefined(host, pre, row_idx, &mut ctx)?);
		}
		if !replaces.is_empty() {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut post_rows,
			};
			result.extend(self.strategy.handle_right_replaces(host, pre, &replaces, &mut ctx)?);
		}
		self.clear_batch(host, side, pre, &pre_keys)?;

		for key_hash in post_order.iter().filter(|key_hash| !pre_groups.contains_key(*key_hash)) {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut post_rows,
			};
			result.extend(self.strategy.handle_insert(
				host,
				post,
				&post_groups[key_hash],
				key_hash,
				&mut ctx,
			)?);
		}
		for row_idx in post_undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut post_rows,
			};
			result.extend(self.strategy.handle_insert_undefined(host, post, row_idx, &mut ctx)?);
		}
		self.arm_batch(host, side, post, &post_keys)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::remove", level = "trace", skip_all, fields(rows = pre.num_rows()))]
	fn apply_join_remove(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let keys = self.compute_join_keys(pre, self.lowered_exprs_of(side))?;

		let (order, groups, undefined) = group_by_key(&keys);
		let mut rows = JoinRows::new(pre, side, host.batch_time());

		for key_hash in &order {
			let indices = &groups[key_hash];
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_remove(host, pre, indices, key_hash, &mut ctx)?);
		}

		for row_idx in undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_remove_undefined(host, pre, row_idx, &mut ctx)?);
		}

		self.clear_batch(host, side, pre, &keys)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::update", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_join_update(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_keys = self.compute_join_keys(pre, self.lowered_exprs_of(side))?;
		let post_keys = self.compute_join_keys(post, self.lowered_exprs_of(side))?;
		let row_count = post.num_rows();
		let post_times = match self.forget_of(side) {
			Some(_) => row_times(post)?,
			None => Vec::new(),
		};
		let mut rows = JoinRows::new(post, side, host.batch_time());
		let pre_numbers = require_row_numbers(pre)?;
		let post_numbers = require_row_numbers(post)?;
		let mut seen = HashSet::with_capacity(row_count * 2);
		let distinct = (0..row_count).all(|idx| {
			seen.insert(pre_numbers[idx])
				&& (post_numbers[idx] == pre_numbers[idx] || seen.insert(post_numbers[idx]))
		});
		if distinct && self.strategy.rewrites_in_place(side, self.ignores_right_changes()) {
			let store = match side {
				JoinSide::Left => &state.left,
				JoinSide::Right => &state.right,
			};
			let in_place: Vec<(GroupId, RowNumber)> = (0..row_count)
				.filter_map(|idx| match (pre_keys[idx], post_keys[idx]) {
					(Some(pre_key), Some(post_key))
						if pre_key == post_key && pre_numbers[idx] == post_numbers[idx] =>
					{
						Some((store.group_of(&pre_key), pre_numbers[idx]))
					}
					_ => None,
				})
				.collect();
			if !in_place.is_empty() {
				let held = store.held_rows(host, &in_place)?;
				rows.hold(in_place.iter().map(|(_, number)| *number).zip(held).collect());
			}
		}
		let mut moves: ForgetMoves = (Vec::new(), Vec::new());

		for row_idx in 0..row_count {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			let renumbered = pre_numbers[row_idx] != post_numbers[row_idx];
			let diffs = match (pre_keys[row_idx], post_keys[row_idx]) {
				(Some(pre_key), Some(post_key)) if !renumbered => {
					let keys = UpdateKeys {
						pre: &pre_key,
						post: &post_key,
					};
					self.strategy.handle_update(host, pre, post, &[row_idx], keys, &mut ctx)?
				}
				(None, None) if !renumbered => self
					.strategy
					.handle_update_both_undefined(host, pre, post, row_idx, &mut ctx)?,
				(pre_key, post_key) => {
					let mut diffs = match pre_key {
						Some(pre_key) => self.strategy.handle_remove(
							host,
							pre,
							&[row_idx],
							&pre_key,
							&mut ctx,
						)?,
						None => self
							.strategy
							.handle_remove_undefined(host, pre, row_idx, &mut ctx)?,
					};
					diffs.extend(match post_key {
						Some(post_key) => self.strategy.handle_insert(
							host,
							post,
							&[row_idx],
							&post_key,
							&mut ctx,
						)?,
						None => self
							.strategy
							.handle_insert_undefined(host, post, row_idx, &mut ctx)?,
					});
					diffs
				}
			};
			result.extend(diffs);
			self.row_join_forget(
				side,
				(pre, post),
				&post_times,
				row_idx,
				(pre_keys[row_idx], post_keys[row_idx]),
				&mut moves,
			)?;
			if !distinct {
				self.move_join_forgets(host, side, &moves.0, &moves.1)?;
				moves = (Vec::new(), Vec::new());
			}
		}
		self.move_join_forgets(host, side, &moves.0, &moves.1)
	}
}

#[cfg(test)]
mod seal_tests {
	use std::{ops::Bound, sync::Arc};

	use arrow_array::{Int32Array, UInt64Array};
	use arrow_schema::Schema;
	use reifydb_catalog::catalog::Catalog;
	use reifydb_codec::row::{bytes::EncodedBytes, operator::state::decode, shape::RowShape};
	use reifydb_core::{
		actors::pending::Pending,
		common::{ChangeVersion, CommitVersion},
		interface::{
			catalog::dictionary::Dictionary,
			store::{MultiVersionRow, RangePage},
		},
		key::{
			any::TaggedKey,
			bound::TaggedKeyBoundRange,
			operator::{
				keyspace::join::{JoinLeft, JoinRight, JoinRowForgetState as JoinRowForget},
				state::{GroupStateKey, KeyspaceId},
				traits::Keyspace,
			},
		},
		metrics::heap::DropCounts,
		value::{batch::batch, column::factory::int4},
	};
	use reifydb_flow::txn::{Find, FlowBatch, FlowGet, Intern, Resolve};
	use reifydb_rql::expression::parse_expression;
	use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_transaction::multi::{RangeScope, transaction::read::MultiReadTransaction};
	use reifydb_value::{
		factory::time::at_millis,
		value::{
			Value,
			container::temporal_array::datetime_array,
			dictionary::DictionaryEntryId,
			system_columns::{SystemColumn, user_columns, with_system_column},
		},
	};

	use super::*;
	use crate::{
		operator::{
			host::TxnHostContext,
			join::strategy::hash::merge_runs,
			sink::DurableSink,
			state::test_utils::test::{scan_operator, whole_keyspace},
			time_column,
		},
		timer::{TimerDue, extension::TimerExtension},
		transaction::{
			FlowTransaction,
			deferred::DeferredTransaction,
			join_forget::{join_due_range, join_forget_key},
			mock::FlowTxn,
			pending_get,
			row_number::RowNumberExtension,
			state::{StateExtension, StateRange},
			substrate::{FlowSubstrate, persist},
		},
	};

	fn join(operator: u64, left_forget: Option<Duration>, right_forget: Option<Duration>) -> JoinOperator {
		join_with(operator, Emit::On, None, left_forget, right_forget)
	}

	fn join_with(
		operator: u64,
		emit: Emit,
		pick: Option<JoinPick>,
		left_forget: Option<Duration>,
		right_forget: Option<Duration>,
	) -> JoinOperator {
		JoinOperator::new(
			JoinSideConfig {
				operator: OperatorId(operator + 1_000),
				exprs: parse_expression("k").expect("the left key parses"),
				schema: Arc::new(Schema::empty()),
			},
			JoinSideConfig {
				operator: OperatorId(operator + 2_000),
				exprs: parse_expression("k").expect("the right key parses"),
				schema: Arc::new(Schema::empty()),
			},
			OperatorId(operator),
			JoinType::Left,
			None,
			Routines::empty(),
			RuntimeContext::testing(0, 1),
			emit,
			false,
			pick,
			left_forget,
			right_forget,
			Arc::new(FlowContext::default()),
		)
		.expect("the join operator must build")
	}

	fn seconds(value: i64) -> Duration {
		Duration::from_seconds(value).unwrap()
	}

	fn txn_at(engine: &TestEngine, step: u64) -> DeferredTransaction {
		let mut txn = engine.flow_txn().at(CommitVersion(step)).deferred();
		txn.set_batch_time(Some(DateTime::from_nanos(
			i64::try_from(step).expect("test step fits in i64 nanoseconds"),
		)));
		txn
	}

	fn rows(keys: &[i32], numbers: &[u64], at: DateTime) -> RecordBatch {
		let columns = batch(vec![int4("k", keys.to_vec())]).unwrap();
		let columns = with_system_column(
			columns,
			SystemColumn::RowNumbers,
			Arc::new(UInt64Array::from(numbers.to_vec())),
		)
		.unwrap();
		with_system_column(columns, SystemColumn::Time, Arc::new(datetime_array(vec![at; keys.len()]))).unwrap()
	}

	fn exprs(op: &JoinOperator, side: JoinSide) -> &[LoweredExpr] {
		match side {
			JoinSide::Left => &op.lowered_left_exprs,
			JoinSide::Right => &op.lowered_right_exprs,
		}
	}

	fn insert(
		op: &mut JoinOperator,
		txn: &mut DeferredTransaction,
		side: JoinSide,
		post: &RecordBatch,
	) -> Vec<Diff> {
		let mut state = JoinState::new();
		let mut result = Vec::new();
		let operator = op.operator;
		op.apply_join_insert(&mut TxnHostContext::new(txn, operator), post, side, &mut state, &mut result)
			.unwrap();
		result
	}

	fn remove(
		op: &mut JoinOperator,
		txn: &mut DeferredTransaction,
		side: JoinSide,
		pre: &RecordBatch,
	) -> Vec<Diff> {
		let mut state = JoinState::new();
		let mut result = Vec::new();
		let operator = op.operator;
		op.apply_join_remove(&mut TxnHostContext::new(txn, operator), pre, side, &mut state, &mut result)
			.unwrap();
		result
	}

	fn update(
		op: &mut JoinOperator,
		txn: &mut DeferredTransaction,
		side: JoinSide,
		pre: &RecordBatch,
		post: &RecordBatch,
	) -> Vec<Diff> {
		let mut state = JoinState::new();
		let mut result = Vec::new();
		let operator = op.operator;
		op.apply_join_update(&mut TxnHostContext::new(txn, operator), pre, post, side, &mut state, &mut result)
			.unwrap();
		result
	}

	fn hash_of(op: &JoinOperator, side: JoinSide, columns: &RecordBatch, row_idx: usize) -> Hash128 {
		op.compute_join_keys(columns, exprs(op, side)).unwrap()[row_idx].expect("the join key is defined")
	}

	fn group_of(hash: &Hash128) -> GroupId {
		GroupId::hashed(*hash)
	}

	fn join_forget_of(
		op: &JoinOperator,
		txn: &mut DeferredTransaction,
		group: GroupId,
		side: JoinSide,
		row_number: u64,
	) -> Option<DateTime> {
		let key = join_forget_key(group, side.tag(), RowNumber(row_number));
		txn.state_get(op.operator, from_ref(&key))
			.unwrap()
			.pop()
			.flatten()
			.map(|row| decode::<JoinRowForget>(&row).unwrap().at)
	}

	fn due_index_rows(op: &JoinOperator, txn: &mut DeferredTransaction) -> usize {
		// The due index is root scoped, so nothing in a group's own range can prove it was cleaned up.
		txn.state_range(op.operator, StateRange::forward(join_due_range(), "test")).unwrap().items.len()
	}

	fn armed_timers(op: &JoinOperator, txn: &mut DeferredTransaction) -> usize {
		txn.state_range(
			op.operator,
			StateRange::forward(whole_keyspace(GroupId::ROOT, KeyspaceId::TIMER_WHEEL), "test"),
		)
		.unwrap()
		.items
		.len()
	}

	fn slot_row(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> Option<(RowNumber, Vec<u8>)> {
		// Reads through the production store, so a slot addressed under the wrong suffix fails here too.
		let state = JoinState::new();
		state.right
			.rows_for_group(&mut TxnHostContext::new(txn, op.operator), group, None, 2)
			.unwrap()
			.into_iter()
			.next()
			.map(|(number, content)| (number, content.as_slice().to_vec()))
	}

	fn slot_holder(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> Option<u64> {
		slot_row(op, txn, group).map(|(number, _)| number.value())
	}

	fn slot_content(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> Vec<u8> {
		slot_row(op, txn, group).expect("the slot must hold a row").1
	}

	fn group_rows(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> usize {
		// no single range spans a group's keyspaces, so the group filter has to happen after the scan
		scan_operator(txn, op.operator)
			.iter()
			.filter(|item| matches!(&item.key, TaggedKey::OperatorState(key) if key.group == group))
			.count()
	}

	fn side_rows(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId, side: JoinSide) -> usize {
		// Names the keyspace through the typed constants so a renumbered side fails here, not silently.
		let keyspace = match side {
			JoinSide::Left => JoinLeft::ID,
			JoinSide::Right => JoinRight::ID,
		};
		txn.state_range(op.operator, StateRange::forward(whole_keyspace(group, keyspace), "test"))
			.unwrap()
			.items
			.len()
	}

	fn ledger_rows(
		op: &JoinOperator,
		txn: &mut DeferredTransaction,
		group: GroupId,
		keyspace: KeyspaceId,
	) -> usize {
		txn.state_range(op.operator, StateRange::forward(whole_keyspace(group, keyspace), "test"))
			.unwrap()
			.items
			.len()
	}

	fn unmatched_mapping(op: &JoinOperator, txn: &mut DeferredTransaction, left: u64) -> Option<RowNumber> {
		txn.get_join_row_numbers(op.operator, &[JoinOperator::unmatched_left_key(RowNumber(left))])
			.unwrap()
			.remove(0)
	}

	fn fire(op: &mut JoinOperator, txn: &mut DeferredTransaction, due: DateTime) -> Option<TimedOutput> {
		// The engine lifts a due timer off the wheel before dispatch, so skipping the disarm reads as a leak.
		let operator = op.operator;
		let timer = Timer {
			due,
			kind: TimerKind::ForgetPass,
			key: JoinOperator::timer_key(),
		};
		txn.disarm_timer(operator, &timer).unwrap();
		op.on_timer(&mut TxnHostContext::new(txn, operator), timer).unwrap()
	}

	fn commit(engine: &TestEngine, txn: &mut DeferredTransaction) {
		// State only reaches the store through the batch, so a durable read must go through a commit first.
		let taken = txn.take_pending();
		persist(&engine.inner().operator_state(), &taken);
	}

	struct CountingTxn {
		inner: DeferredTransaction,
		scan_starts: Vec<EncodedKey>,
	}

	impl CountingTxn {
		fn scans_from(&self, start: &EncodedKey) -> usize {
			self.scan_starts.iter().filter(|recorded| recorded.as_slice() == start.as_slice()).count()
		}
	}

	impl FlowGet for CountingTxn {
		fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
			pending_get(self, keys)
		}
	}

	impl FlowBatch for CountingTxn {
		fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
			self.pending_mut().insert(keys, rows);
			Ok(())
		}

		fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
			self.pending_mut().remove(keys);
			Ok(())
		}
	}

	impl Resolve for CountingTxn {
		fn dictionary(&mut self, _id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
			panic!("a join over plain columns never resolves a dictionary")
		}

		fn resolve(
			&mut self,
			_dictionary: &Dictionary,
			_ids: &[DictionaryEntryId],
		) -> Result<Vec<Option<Value>>, ValueError> {
			panic!("a join over plain columns never resolves a dictionary")
		}
	}

	impl Find for CountingTxn {
		fn find(
			&mut self,
			_dictionary: &Dictionary,
			_values: &[Value],
		) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
			panic!("a join over plain columns never finds a dictionary value")
		}
	}

	impl Intern for CountingTxn {
		fn intern(
			&mut self,
			_dictionary: &Dictionary,
			_values: &[Value],
		) -> Result<Vec<DictionaryEntryId>, ValueError> {
			panic!("a join over plain columns never interns a dictionary value")
		}
	}

	impl FlowTransaction for CountingTxn {
		fn version(&self) -> CommitVersion {
			self.inner.version()
		}

		fn context(&self) -> &Arc<TransactionContext> {
			self.inner.context()
		}

		fn clock(&self) -> &Clock {
			self.inner.clock()
		}

		fn catalog(&self) -> &Catalog {
			self.inner.catalog()
		}

		fn query(&self) -> MultiReadTransaction {
			self.inner.query()
		}

		fn substrate(&self) -> &FlowSubstrate {
			self.inner.substrate()
		}

		fn pending(&self) -> &Pending {
			self.inner.pending()
		}

		fn pending_mut(&mut self) -> &mut Pending {
			self.inner.pending_mut()
		}

		fn armed_mut(&mut self) -> &mut Vec<TimerDue> {
			self.inner.armed_mut()
		}

		fn batch_time_if_set(&self) -> Option<DateTime> {
			self.inner.batch_time_if_set()
		}

		fn set_batch_time(&mut self, at: Option<DateTime>) {
			self.inner.set_batch_time(at)
		}

		fn flow_watermark(&self) -> Option<DateTime> {
			self.inner.flow_watermark()
		}

		fn set_flow_watermark(&mut self, flow_watermark: DateTime) {
			self.inner.set_flow_watermark(flow_watermark)
		}

		fn source_watermark_cache(&mut self) -> &mut HashMap<OperatorId, i64> {
			self.inner.source_watermark_cache()
		}

		fn row_shape_cache(&mut self, operator: OperatorId) -> &mut HashMap<EncodedKey, RowShape> {
			self.inner.row_shape_cache(operator)
		}

		fn run_durable_sink(
			&mut self,
			sink: &mut dyn DurableSink,
			change: Change,
		) -> Result<Change, ValueError> {
			self.inner.run_durable_sink(sink, change)
		}

		fn run_durable_sink_timer(
			&mut self,
			sink: &mut dyn DurableSink,
			timer: Timer,
		) -> Result<Option<TimedOutput>, ValueError> {
			self.inner.run_durable_sink_timer(sink, timer)
		}

		fn storage_get_many(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
			self.inner.storage_get_many(keys)
		}

		fn storage_range(
			&mut self,
			range: TaggedKeyBoundRange,
			scope: RangeScope,
			page: RangePage,
		) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
			// a repeated enumeration of one keyspace must show up here as a repeated start bound
			match range.encode().start {
				Bound::Included(start) | Bound::Excluded(start) => self.scan_starts.push(start),
				Bound::Unbounded => {}
			}
			self.inner.storage_range(range, scope, page)
		}

		fn fetch_state(
			&mut self,
			id: OperatorId,
			keys: &[GroupStateKey],
		) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
			self.inner.fetch_state(id, keys)
		}
	}

	fn left_scan_start(operator: OperatorId, group: GroupId) -> EncodedKey {
		// unprefixed this start matches no range the operator actually issues, so the count would read zero
		let range = whole_keyspace(group, JoinLeft::ID).for_operator(operator).encode();
		match range.start {
			Bound::Included(key) | Bound::Excluded(key) => key,
			Bound::Unbounded => panic!("a keyspace range must be bounded below"),
		}
	}

	fn left_scans_freeing_due_rights(operator: u64, rights: usize) -> usize {
		// one key, six left rows that outlive the fire, and `rights` right rows all due at the same instant
		let engine = TestEngine::new();
		let mut op = join(operator, Some(seconds(3_600)), Some(seconds(10)));
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7; 6], &[1, 2, 3, 4, 5, 6], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let numbers: Vec<u64> = (0..rights as u64).map(|offset| 100 + offset).collect();
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&vec![7; rights], &numbers, at_millis(9_000)));
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		let start = left_scan_start(op.operator, group);

		let mut counting = CountingTxn {
			inner: txn,
			scan_starts: Vec::new(),
		};
		let timer = Timer {
			due: at_millis(19_001),
			kind: TimerKind::ForgetPass,
			key: JoinOperator::timer_key(),
		};
		counting.disarm_timer(op.operator, &timer).unwrap();
		let operator = op.operator;
		op.on_timer(&mut TxnHostContext::new(&mut counting, operator), timer).unwrap();

		counting.scans_from(&start)
	}

	#[test]
	fn an_inserted_row_is_armed_one_forget_past_its_own_event_time() {
		// the join forget entry must be the row's own event time, not wall-clock, or a backfilled row evicts on
		// arrival
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));

		insert(&mut op, &mut txn, JoinSide::Left, &left);

		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(15_001)),
			"the due time is event time + forget + the strict gate step"
		);
		assert_eq!(armed_timers(&op, &mut txn), 1, "and exactly one forget pass timer covers the operator");
	}

	#[test]
	fn a_row_armed_below_a_settled_scan_start_is_still_forgotten() {
		// a pass settles the scan start at the earliest live forget entry and the next pass starts its due scan
		// there, so a backfilled row arming beneath that scan start is reachable only because arming lowers it
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let early = rows(&[7], &[1], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &early);
		let group = group_of(&hash_of(&op, JoinSide::Left, &early, 0));

		fire(&mut op, &mut txn, at_millis(9_000));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 1),
			Some(at_millis(15_001)),
			"the pass must settle its scan start on this forget entry, which outlives the fire"
		);

		insert(&mut op, &mut txn, JoinSide::Left, &rows(&[7], &[2], at_millis(1_000)));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 2),
			Some(at_millis(11_001)),
			"the backfilled row must arm below the settled scan start or this test proves nothing"
		);

		fire(&mut op, &mut txn, at_millis(12_000));

		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 2),
			None,
			"a due scan that starts above the backfilled row leaves it unforgotten forever"
		);
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 1),
			Some(at_millis(15_001)),
			"and the row past the fire must keep its arming"
		);
	}

	#[test]
	fn an_update_moves_the_rows_timer_rather_than_adding_a_second() {
		// Without cancelling the old arming the row is addressed twice and the stale one fires while it lives.
		let engine = TestEngine::new();
		let mut op = join(2, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let pre = rows(&[7], &[42], at_millis(5_000));
		let post = rows(&[7], &[42], at_millis(20_000));
		insert(&mut op, &mut txn, JoinSide::Left, &pre);

		update(&mut op, &mut txn, JoinSide::Left, &pre, &post);

		let group = group_of(&hash_of(&op, JoinSide::Left, &post, 0));
		assert_eq!(armed_timers(&op, &mut txn), 1, "an update re-arms one timer, it does not add one");
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(30_001)),
			"and the due time follows the row's own last write"
		);
	}

	#[test]
	fn a_row_still_inside_its_forget_survives_a_forget_pass_fire() {
		// The gate is strict: a row whose due time lands one tick past the fire must not be forgotten yet.
		let engine = TestEngine::new();
		let mut op = join(3, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));

		fire(&mut op, &mut txn, at_millis(15_000));

		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "the row must keep its state");
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(15_001)),
			"and its join forget entry must survive untouched"
		);
		assert_eq!(armed_timers(&op, &mut txn), 1, "its timer is not due and must be armed again");
	}

	#[test]
	fn removing_a_row_takes_its_join_forget_and_its_timer_with_it() {
		// A source delete leaves no row to forget, so a join forget entry left behind fires against state that
		// is gone.
		let engine = TestEngine::new();
		let mut op = join(4, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));

		remove(&mut op, &mut txn, JoinSide::Left, &left);

		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			None,
			"the join forget entry must go with the row"
		);
		assert_eq!(armed_timers(&op, &mut txn), 0, "and the timer that addressed it must be disarmed");
	}

	#[test]
	fn a_sibling_row_under_the_same_key_outlives_its_forgotten_neighbour() {
		// A join group holds many rows, so freeing due rows must free exactly one and re-arm on the next
		// earliest.
		let engine = TestEngine::new();
		let mut op = join(5, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let early = rows(&[7], &[1], at_millis(5_000));
		let late = rows(&[7], &[2], at_millis(50_000));
		insert(&mut op, &mut txn, JoinSide::Left, &early);
		insert(&mut op, &mut txn, JoinSide::Left, &late);
		let group = group_of(&hash_of(&op, JoinSide::Left, &early, 0));

		fire(&mut op, &mut txn, at_millis(15_001));

		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 1),
			None,
			"the due row's join forget entry must go"
		);
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 2),
			Some(at_millis(60_001)),
			"its neighbour under the same key must keep its own join forget entry"
		);
		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "exactly one row was freed");
		assert_eq!(
			armed_timers(&op, &mut txn),
			1,
			"and the operator re-arms on the next earliest join forget entry"
		);
	}

	#[test]
	fn right_side_traffic_never_extends_a_left_rows_join_forget() {
		// A match is not a write to the left row; advancing its join forget entry would keep a joined row alive
		// forever.
		let engine = TestEngine::new();
		let mut op = join(6, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));

		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));

		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(15_001)),
			"the left join forget entry must still name the left row's own last write"
		);
		assert_eq!(armed_timers(&op, &mut txn), 1, "and a side with no forget must arm nothing of its own");
	}

	#[test]
	fn a_join_without_a_forget_arms_nothing_at_all() {
		// Arming without a forget leaves one timer and one join forget entry per row that nothing ever
		// collects.
		let engine = TestEngine::new();
		let mut op = join(7, None, None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));

		insert(&mut op, &mut txn, JoinSide::Left, &left);

		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			None,
			"no forget means no join forget entry"
		);
		assert_eq!(armed_timers(&op, &mut txn), 0, "and no timer");
	}

	#[test]
	fn a_forgotten_row_frees_its_state_its_join_forget_and_its_output_mapping_without_emitting() {
		// A forgotten row is immutable downstream, so it must emit nothing while its mapping is forgotten.
		let engine = TestEngine::new();
		let mut op = join(8, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		assert!(unmatched_mapping(&op, &mut txn, 42).is_some(), "precondition: the row published downstream");

		let emitted = fire(&mut op, &mut txn, at_millis(15_001));

		assert!(emitted.is_none(), "freeing a forgotten row must publish no diff at all");
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			None,
			"the join forget entry must go"
		);
		assert_eq!(
			unmatched_mapping(&op, &mut txn, 42),
			None,
			"and so must the output row number, or one leaks per emitted row forever"
		);
	}

	#[test]
	fn a_key_whose_last_row_was_forgotten_loses_the_group_that_carried_it() {
		// a group's rows only leave through the forget pass, so freeing the last row must queue it
		let engine = TestEngine::new();
		let mut op = join(9, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let hash = hash_of(&op, JoinSide::Left, &left, 0);
		let group = group_of(&hash);

		fire(&mut op, &mut txn, at_millis(15_001));

		assert_eq!(group_rows(&op, &mut txn, group), 0, "the group's range must be left empty");
		assert_eq!(armed_timers(&op, &mut txn), 0, "and the timer that drove the forget must not re-arm");
	}

	#[test]
	fn a_group_is_only_forgotten_once_both_sides_hold_nothing() {
		// Both sides share one group, so queueing on the first empty side forgets rows the other still reads.
		let engine = TestEngine::new();
		let mut op = join(10, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
		let hash = hash_of(&op, JoinSide::Left, &left, 0);
		let group = group_of(&hash);

		fire(&mut op, &mut txn, at_millis(15_001));

		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 0, "the left row is past its own forget");
		assert_eq!(
			side_rows(&op, &mut txn, group, JoinSide::Right),
			1,
			"an unforgotten side keeps its rows and no join forget entry holds the group open on its behalf"
		);
	}

	#[test]
	fn a_row_short_of_its_own_forget_holds_the_groups_timer_open() {
		// The two sides are forgotten on independent spans, so the group re-arms on whichever forget entry is
		// next due.
		let engine = TestEngine::new();
		let mut op = join(11, Some(seconds(10)), Some(seconds(3_600)));
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
		let hash = hash_of(&op, JoinSide::Left, &left, 0);
		let group = group_of(&hash);

		fire(&mut op, &mut txn, at_millis(15_001));

		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 0, "the left row is past its own forget");
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Right, 99),
			Some(at_millis(3_609_001)),
			"the right row keeps the join forget entry its own longer forget gave it"
		);
		assert_eq!(
			armed_timers(&op, &mut txn),
			1,
			"and the operator re-arms on that join forget entry rather than dropping it"
		);
	}

	#[test]
	fn a_latest_join_forgets_both_sides_on_their_own_forget() {
		// A latest join holds one right row per key, and that row must still arm its own forget.
		let engine = TestEngine::new();
		let mut op = join_with(12, Emit::On, Some(JoinPick::latest()), Some(seconds(10)), Some(seconds(10)));
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));

		insert(&mut op, &mut txn, JoinSide::Left, &left);

		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(15_001)),
			"the left side is an ordinary row set and must be forgotten normally"
		);
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Right, 99),
			Some(at_millis(19_001)),
			"the right row is an ordinary kept row and must be forgotten on its own forget"
		);
		assert_eq!(
			armed_timers(&op, &mut txn),
			1,
			"and one timer covers the group's earliest join forget entry"
		);
	}

	#[test]
	fn a_latest_join_keeps_only_the_winning_right_row_per_key() {
		// Keeping every right row per key is what grew the right side to one row per source row.
		let engine = TestEngine::new();
		let mut op = join_with(15, Emit::On, Some(JoinPick::latest()), None, None);
		let mut txn = txn_at(&engine, 100);

		let older = rows(&[7], &[99], at_millis(9_000));
		insert(&mut op, &mut txn, JoinSide::Right, &older);
		let newer = rows(&[7], &[100], at_millis(12_000));
		insert(&mut op, &mut txn, JoinSide::Right, &newer);

		let group = group_of(&hash_of(&op, JoinSide::Right, &older, 0));
		assert_eq!(
			side_rows(&op, &mut txn, group, JoinSide::Right),
			1,
			"a second right row under one key must replace the slot, never accumulate beside it"
		);
		assert_eq!(
			slot_holder(&op, &mut txn, group),
			Some(100),
			"the row the pick selects must be the one left in the slot, not whichever arrived first"
		);
	}

	#[test]
	fn a_latest_join_slot_takes_a_rewrite_of_the_row_it_already_holds() {
		// A row updated in place cannot outrank itself on the pick, so the tie must go to the rewrite.
		let engine = TestEngine::new();
		let mut op = join_with(17, Emit::On, Some(JoinPick::latest()), None, None);
		let mut txn = txn_at(&engine, 100);

		let first = rows(&[7], &[99], at_millis(9_000));
		insert(&mut op, &mut txn, JoinSide::Right, &first);
		let group = group_of(&hash_of(&op, JoinSide::Right, &first, 0));
		let before = slot_content(&op, &mut txn, group);

		let rewritten = rows(&[7], &[99], at_millis(3_000));
		insert(&mut op, &mut txn, JoinSide::Right, &rewritten);

		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Right), 1, "a rewrite must not add a second row");
		assert_ne!(
			slot_content(&op, &mut txn, group),
			before,
			"a rewrite of the held row must replace its content even when the pick ranks it lower"
		);
	}

	#[test]
	fn a_latest_join_clears_its_slot_only_for_the_row_it_holds() {
		// Clearing the slot for a row it never held would silently unmatch every left row under that key.
		let engine = TestEngine::new();
		let mut op = join_with(16, Emit::On, Some(JoinPick::latest()), None, None);
		let mut txn = txn_at(&engine, 100);

		let held = rows(&[7], &[99], at_millis(9_000));
		insert(&mut op, &mut txn, JoinSide::Right, &held);
		let group = group_of(&hash_of(&op, JoinSide::Right, &held, 0));

		let stranger = rows(&[7], &[42], at_millis(5_000));
		remove(&mut op, &mut txn, JoinSide::Right, &stranger);
		assert_eq!(
			slot_holder(&op, &mut txn, group),
			Some(99),
			"retracting a row number the slot does not hold must leave the slot untouched"
		);

		remove(&mut op, &mut txn, JoinSide::Right, &held);
		assert_eq!(
			side_rows(&op, &mut txn, group, JoinSide::Right),
			0,
			"retracting the row the slot does hold must clear it"
		);
	}

	#[test]
	fn a_snapshot_join_forgets_both_sides_on_their_own_forget() {
		// A sealed right row stashes its bytes into the pin, so pinning it no longer means it may never be
		// forgotten.
		let engine = TestEngine::new();
		let mut op = join_with(13, Emit::Off, None, Some(seconds(10)), Some(seconds(10)));
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));

		insert(&mut op, &mut txn, JoinSide::Left, &left);

		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(15_001)),
			"the left side is unaffected by the flag and must be forgotten normally"
		);
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Right, 99),
			Some(at_millis(19_001)),
			"and the pinned right row must arm too, or a snapshot join grows without bound"
		);
		assert_eq!(
			armed_timers(&op, &mut txn),
			1,
			"and one timer covers the group's earliest join forget entry"
		);
	}

	#[test]
	fn a_forgotten_left_row_releases_the_published_ledger_it_held() {
		// A pin is refcounted, so a left row forgotten without releasing holds its stashed copy forever.
		let engine = TestEngine::new();
		let mut op = join_with(14, Emit::Off, None, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		assert_eq!(
			ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED),
			1,
			"precondition: it published"
		);
		assert_eq!(ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PIN), 1, "precondition: it pinned");

		fire(&mut op, &mut txn, at_millis(15_001));

		assert_eq!(
			ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED),
			0,
			"the published pair must go with the left row that owned it"
		);
		assert_eq!(
			ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PIN),
			0,
			"and its last reference must take the pin with it"
		);
		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Right), 1, "while the right row it read survives");
	}

	#[test]
	fn an_update_to_a_forgotten_snapshot_latest_left_row_never_lands_on_its_immutable_id() {
		// Forgetting is silent, so the immutable row keeps its id and a post published there overwrites
		// history.
		let engine = TestEngine::new();
		let mut op = join_with(18, Emit::Off, Some(JoinPick::latest()), Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
		let published = insert(&mut op, &mut txn, JoinSide::Left, &rows(&[7], &[42], at_millis(5_000)));
		let immutable: Vec<RowNumber> = published
			.iter()
			.filter_map(|diff| diff.post())
			.flat_map(|post| require_row_numbers(post).unwrap().to_vec())
			.collect();
		assert_eq!(immutable.len(), 1, "precondition: the left row published once, got {published:?}");

		fire(&mut op, &mut txn, at_millis(15_001));
		let out = update(
			&mut op,
			&mut txn,
			JoinSide::Left,
			&rows(&[7], &[42], at_millis(5_000)),
			&rows(&[7], &[42], at_millis(20_000)),
		);

		let landed: Vec<RowNumber> = out
			.iter()
			.filter_map(|diff| diff.post())
			.flat_map(|post| require_row_numbers(post).unwrap().to_vec())
			.collect();
		assert_eq!(landed.len(), 1, "the post of the forgotten row is published once, got {out:?}");
		assert_ne!(landed, immutable, "the post must take a fresh id beside the immutable row, never its id");
	}

	#[test]
	fn a_siblings_pin_on_the_same_right_row_survives_its_forgotten_neighbour() {
		// Release must be scoped to the forgotten left row, or a live sibling loses the version it published.
		let engine = TestEngine::new();
		let mut op = join_with(15, Emit::Off, None, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let early = rows(&[7], &[1], at_millis(5_000));
		let late = rows(&[7], &[2], at_millis(50_000));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
		insert(&mut op, &mut txn, JoinSide::Left, &early);
		insert(&mut op, &mut txn, JoinSide::Left, &late);
		let group = group_of(&hash_of(&op, JoinSide::Left, &early, 0));
		assert_eq!(
			ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED),
			2,
			"precondition: both published"
		);

		fire(&mut op, &mut txn, at_millis(15_001));

		assert_eq!(
			ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED),
			1,
			"exactly the forgotten row's pair goes, never its neighbour's"
		);
		assert_eq!(
			ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PIN),
			1,
			"and the pin the sibling still references must stay"
		);
	}

	#[test]
	fn a_committed_join_forget_leaves_neither_of_its_two_rows_behind_once_its_group_is_forgotten() {
		// A sweep visits the group's own partition, so the root due row must never outlive the group it names.
		let engine = TestEngine::new();
		let mut op = join(16, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let left = rows(&[7], &[42], at_millis(5_000));
		insert(&mut op, &mut txn, JoinSide::Left, &left);
		let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
		commit(&engine, &mut txn);
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(15_001)),
			"precondition: the group scoped join forget entry is durable, not merely in the batch"
		);
		assert_eq!(due_index_rows(&op, &mut txn), 1, "precondition: so is the root due row indexing it");

		fire(&mut op, &mut txn, at_millis(15_001));
		commit(&engine, &mut txn);

		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			None,
			"a group driven through free, enqueue and drain must leave no join forget row"
		);
		assert_eq!(due_index_rows(&op, &mut txn), 0, "and no root due row pointing back into it");
	}

	#[test]
	fn forgotten_right_rows_enumerate_their_groups_left_side_once_not_once_each() {
		// the left side never changes under the right sweep, so re-reading it per right row is a wasted scan
		let one = left_scans_freeing_due_rights(20, 1);
		let four = left_scans_freeing_due_rights(21, 4);

		assert_eq!(
			one, 1,
			"exactly one left read: the composite key enumeration; the row forget probe vetoes the drain \
			 before the left side is read again"
		);
		assert_eq!(four, one, "four forgotten rights must not cost four enumerations of the same left side");
	}

	fn sequenced(keys: &[i32], numbers: &[u64], sequences: &[u64], at: DateTime) -> RecordBatch {
		with_system_column(
			rows(keys, numbers, at),
			SystemColumn::Sequence,
			Arc::new(UInt64Array::from(sequences.to_vec())),
		)
		.unwrap()
	}

	fn column_names(diffs: &[Diff]) -> Vec<Vec<String>> {
		diffs.iter()
			.flat_map(|diff| diff.pre().into_iter().chain(diff.post()))
			.map(|batch| batch.schema_ref().fields().iter().map(|field| field.name().clone()).collect())
			.collect()
	}

	fn carries_sequence(diffs: &[Diff]) -> bool {
		column_names(diffs).iter().any(|names| names.iter().any(|name| name == SystemColumn::Sequence.name()))
	}

	#[test]
	fn a_right_driven_update_emits_no_sequence() {
		// a joined row must never carry a sequence, even when its left row is rebuilt from join state
		let engine = TestEngine::new();
		let mut op = join(1, None, None);
		let mut txn = txn_at(&engine, 100);
		insert(&mut op, &mut txn, JoinSide::Left, &sequenced(&[7], &[1], &[11], at_millis(5_000)));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(5_000)));

		let out = update(
			&mut op,
			&mut txn,
			JoinSide::Right,
			&rows(&[7], &[100], at_millis(5_000)),
			&rows(&[7], &[100], at_millis(6_000)),
		);

		assert!(!out.is_empty(), "the right update must reach the joined row or this test proves nothing");
		assert!(
			!carries_sequence(&out),
			"a joined row must never carry a sequence, got {:?}",
			column_names(&out)
		);
	}

	#[test]
	fn a_left_driven_update_emits_no_sequence() {
		// a joined row must never carry a sequence, even when the incoming left batch has one
		let engine = TestEngine::new();
		let mut op = join(1, None, None);
		let mut txn = txn_at(&engine, 100);
		insert(&mut op, &mut txn, JoinSide::Left, &sequenced(&[7], &[1], &[11], at_millis(5_000)));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(5_000)));

		let out = update(
			&mut op,
			&mut txn,
			JoinSide::Left,
			&sequenced(&[7], &[1], &[11], at_millis(5_000)),
			&sequenced(&[7], &[1], &[12], at_millis(6_000)),
		);

		assert!(!out.is_empty(), "the left update must reach the joined row or this test proves nothing");
		assert!(
			!carries_sequence(&out),
			"a joined row must never carry a sequence, got {:?}",
			column_names(&out)
		);
	}

	#[test]
	fn left_and_right_driven_updates_emit_one_column_set() {
		// otherwise one joined row has two column sets, which splits batches and breaks same-row folding
		let engine = TestEngine::new();
		let mut op = join(1, None, None);
		let mut txn = txn_at(&engine, 100);
		insert(&mut op, &mut txn, JoinSide::Left, &sequenced(&[7], &[1], &[11], at_millis(5_000)));
		insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(5_000)));

		let left = update(
			&mut op,
			&mut txn,
			JoinSide::Left,
			&sequenced(&[7], &[1], &[11], at_millis(5_000)),
			&sequenced(&[7], &[1], &[12], at_millis(6_000)),
		);
		let right = update(
			&mut op,
			&mut txn,
			JoinSide::Right,
			&rows(&[7], &[100], at_millis(5_000)),
			&rows(&[7], &[100], at_millis(7_000)),
		);

		let mut sets = column_names(&left);
		sets.extend(column_names(&right));
		sets.dedup();
		assert_eq!(sets.len(), 1, "left and right driven output must share one column set, got {sets:?}");
	}

	#[test]
	fn a_batched_slot_republish_emits_the_cells_the_per_key_path_emits() {
		// Batching keys must never change a row's id, time or right cells, or put a value where the per-key
		// path emits none.
		let priced = |keys: &[i32], values: &[i32], numbers: &[u64], at: DateTime| {
			let columns = batch(vec![int4("k", keys.to_vec()), int4("v", values.to_vec())]).unwrap();
			let columns = with_system_column(
				columns,
				SystemColumn::RowNumbers,
				Arc::new(UInt64Array::from(numbers.to_vec())),
			)
			.unwrap();
			with_system_column(columns, SystemColumn::Time, Arc::new(datetime_array(vec![at; keys.len()])))
				.unwrap()
		};
		let cells = |columns: &RecordBatch, rows: &[usize]| -> Vec<(String, Vec<Value>)> {
			columns.schema_ref()
				.fields()
				.iter()
				.zip(columns.columns())
				.map(|(field, array)| {
					let view = ColumnView::try_from((array, field.as_ref())).unwrap();
					(field.name().clone(), rows.iter().map(|&row| view.get_value(row)).collect())
				})
				.collect()
		};
		let left_a = rows(&[1, 1], &[10, 11], at_millis(5_000));
		let left_b = rows(&[2], &[12], at_millis(9_000));
		let left_c = rows(&[3], &[13], at_millis(4_000));
		let slot_a = priced(&[1], &[100], &[50], at_millis(7_000));
		let slot_c = priced(&[3], &[300], &[51], at_millis(2_000));
		let with_right = |slot: &RecordBatch| {
			let fields: Vec<FieldRef> = user_columns(slot).map(|(field, _)| field.clone()).collect();
			JoinOperator::new(
				JoinSideConfig {
					operator: OperatorId(1_019),
					exprs: parse_expression("k").expect("the left key parses"),
					schema: Arc::new(Schema::empty()),
				},
				JoinSideConfig {
					operator: OperatorId(2_019),
					exprs: parse_expression("k").expect("the right key parses"),
					schema: Arc::new(Schema::new(fields)),
				},
				OperatorId(19),
				JoinType::Left,
				None,
				Routines::empty(),
				RuntimeContext::testing(0, 1),
				Emit::On,
				false,
				Some(JoinPick::latest()),
				None,
				None,
				Arc::new(FlowContext::default()),
			)
			.expect("the join operator must build")
		};

		let op = with_right(&slot_a);
		let engine = TestEngine::new();
		let mut txn = txn_at(&engine, 100);
		let mut host = TxnHostContext::new(&mut txn, op.operator);
		let a = op.latest_columns(&mut host, &left_a, &[0, 1], Some(&slot_a), Identity::Mint).unwrap();
		let b = op.latest_columns(&mut host, &left_b, &[0], None, Identity::Mint).unwrap();
		let c = op.latest_columns(&mut host, &left_c, &[0], Some(&slot_c), Identity::Mint).unwrap();

		let op = with_right(&slot_a);
		let engine = TestEngine::new();
		let mut txn = txn_at(&engine, 100);
		let mut host = TxnHostContext::new(&mut txn, op.operator);
		let left = merge_runs(vec![left_a, left_b, left_c], JoinSide::Left).unwrap();
		let slots = merge_runs(vec![slot_a, slot_c], JoinSide::Right).unwrap();
		let batched = op
			.latest_columns_slots(
				&mut host,
				&left,
				&[0, 1, 2, 3],
				&slots,
				&[Some(0), Some(0), None, Some(1)],
				Identity::Mint,
			)
			.unwrap();

		assert_eq!(
			batched.fresh.num_rows(),
			4,
			"every left row is new to both paths, so all four must be fresh"
		);
		for (part, rows, name) in
			[(&a.fresh, vec![0, 1], "a"), (&b.fresh, vec![2], "b"), (&c.fresh, vec![3], "c")]
		{
			let own: Vec<usize> = (0..part.num_rows()).collect();
			assert_eq!(
				cells(&batched.fresh, &rows),
				cells(part, &own),
				"key {name} must emit the same cells batched and per key"
			);
		}
	}

	fn apply_left(op: &mut JoinOperator, txn: &mut DeferredTransaction, diff: Diff) -> Vec<Diff> {
		let change = Change::from_flow(
			OperatorId(op.operator.0 + 1_000),
			ChangeVersion::from(CommitVersion(100)),
			vec![diff],
			DateTime::default(),
		);
		let operator = op.operator;
		op.apply(&mut TxnHostContext::new(txn, operator), change).unwrap().diffs.to_vec()
	}

	#[test]
	fn a_left_insert_past_the_seal_never_reaches_the_join() {
		// a row older than the seal must be dropped before it arms state, or forgotten state comes back
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		txn.set_flow_watermark(at_millis(30_000));
		let late = rows(&[7], &[42], at_millis(5_000));

		let out = apply_left(&mut op, &mut txn, Diff::insert(late.clone()));

		assert!(out.is_empty(), "a sealed left insert must emit nothing, got {out:?}");
		let group = group_of(&hash_of(&op, JoinSide::Left, &late, 0));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			None,
			"and must arm no forget entry"
		);
	}

	#[test]
	fn a_flow_watermark_falling_back_after_a_forget_pass_still_drops_the_forgotten_row() {
		// a newly attached source drags the flow watermark down; without the ledger the forgotten row is
		// re-admitted
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let row = rows(&[7], &[42], at_millis(1_000));
		apply_left(&mut op, &mut txn, Diff::insert(row.clone()));
		fire(&mut op, &mut txn, at_millis(12_000));
		let group = group_of(&hash_of(&op, JoinSide::Left, &row, 0));
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			None,
			"the forget pass must have forgotten the row or this test proves nothing"
		);

		txn.set_flow_watermark(at_millis(3_000));
		let out = apply_left(&mut op, &mut txn, Diff::update(row.clone(), row));

		assert!(
			out.is_empty(),
			"an update of a forgotten row past the forget pass must be dropped, got {out:?}"
		);
	}

	#[test]
	fn a_row_exactly_at_the_first_admitted_instant_is_kept_and_one_nanosecond_earlier_is_dropped() {
		// the seal edge is inclusive on the admitted side; off by one either way drops live rows or keeps
		// sealed ones
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		txn.set_flow_watermark(at_millis(30_000));
		let first_admitted = DateTime::from_nanos(19_999_000_001);

		let kept = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[1], first_admitted)));
		let dropped = apply_left(
			&mut op,
			&mut txn,
			Diff::insert(rows(&[8], &[2], DateTime::from_nanos(19_999_000_000))),
		);

		assert_eq!(kept.len(), 1, "a row at the first admitted instant must reach the output");
		assert!(dropped.is_empty(), "a row one nanosecond before it must be dropped, got {dropped:?}");
	}

	#[test]
	fn a_row_without_a_time_is_never_dropped_as_sealed() {
		// a row with no time cannot be judged against the seal, so it must pass rather than vanish
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		txn.set_flow_watermark(at_millis(30_000));
		let columns = batch(vec![int4("k", vec![7, 8])]).unwrap();
		let columns = with_system_column(
			columns,
			SystemColumn::RowNumbers,
			Arc::new(UInt64Array::from(vec![1u64, 2])),
		)
		.unwrap();
		let mixed =
			with_system_column(columns, SystemColumn::Time, time_column([None, Some(at_millis(5_000))]))
				.unwrap();

		let out = apply_left(&mut op, &mut txn, Diff::insert(mixed));

		let [
			Diff::Insert {
				post,
				..
			},
		] = out.as_slice()
		else {
			panic!("exactly one insert must reach the output, got {out:?}");
		};
		let keys = post.column_by_name("k").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
		assert_eq!(keys.values().to_vec(), vec![7], "only the untimed row survives beside a sealed one");
	}

	#[test]
	fn a_join_without_a_drop_never_drops_an_old_row() {
		// with no seal span there is no seal, so even an ancient row must pass
		let engine = TestEngine::new();
		let mut op = join(1, None, None);
		let mut txn = txn_at(&engine, 100);
		txn.set_flow_watermark(at_millis(300_000));

		let out = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[1], at_millis(1_000))));

		assert_eq!(out.len(), 1, "a join with no drop must keep every row, got {out:?}");
	}

	#[test]
	fn a_left_remove_past_the_seal_is_dropped_even_before_its_forget_runs() {
		// past the seal the row is as good as forgotten, so its remove must not retract the published row
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let row = rows(&[7], &[42], at_millis(5_000));
		assert_eq!(
			apply_left(&mut op, &mut txn, Diff::insert(row.clone())).len(),
			1,
			"precondition: the row publishes"
		);
		txn.set_flow_watermark(at_millis(30_000));

		let out = apply_left(&mut op, &mut txn, Diff::remove(row));

		assert!(out.is_empty(), "a remove past the seal must be dropped, got {out:?}");
	}

	#[test]
	fn each_join_seal_reason_counts_only_its_own_kind() {
		// one shared counter would hide which harm happened: a missing row, a stale update or a stale row
		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let live = rows(&[7], &[42], at_millis(5_000));
		apply_left(&mut op, &mut txn, Diff::insert(live.clone()));
		txn.set_flow_watermark(at_millis(30_000));

		apply_left(&mut op, &mut txn, Diff::insert(rows(&[8, 9], &[43, 44], at_millis(1_000))));
		apply_left(&mut op, &mut txn, Diff::update(live.clone(), live.clone()));
		apply_left(&mut op, &mut txn, Diff::remove(live));

		assert_eq!(op.sealed_inserts.total(), 2, "two sealed inserts in one batch");
		assert_eq!(op.sealed_updates.total(), 1, "one sealed update");
		assert_eq!(op.sealed_removes.total(), 1, "one sealed remove");
	}

	#[test]
	fn a_join_without_a_drop_reports_no_seal_drop_reasons() {
		// a zero row must mean nothing dropped yet, never an operator that cannot drop at all
		let op = join(1, None, None);

		assert_eq!(op.sample().expect("a join reports a sample").drops, DropCounts::default());
	}

	#[test]
	fn the_join_sample_reports_its_seal_drops_by_reason() {
		// a drop the sample does not carry never reaches system metrics, so late input stays invisible

		let engine = TestEngine::new();
		let mut op = join(1, Some(seconds(10)), None);
		let mut txn = txn_at(&engine, 100);
		let live = rows(&[7], &[42], at_millis(5_000));
		let all = rows(&[7, 5, 6], &[42, 40, 41], at_millis(5_000));
		apply_left(&mut op, &mut txn, Diff::insert(all.clone()));
		txn.set_flow_watermark(at_millis(30_000));

		apply_left(&mut op, &mut txn, Diff::insert(rows(&[8, 9], &[43, 44], at_millis(1_000))));
		apply_left(&mut op, &mut txn, Diff::update(live.clone(), live));
		apply_left(&mut op, &mut txn, Diff::remove(all));

		assert_eq!(
			op.sample().expect("the operator reports a sample").drops,
			DropCounts {
				inserts_past_seal: Some(2),
				updates_past_seal: Some(1),
				removes_past_seal: Some(3),
				..DropCounts::default()
			},
			"the sample must carry each seal count under its own reason"
		);
	}

	#[test]
	fn a_side_with_a_drop_shorter_than_its_forget_refuses_late_rows_and_keeps_stored_rows_until_the_forget() {
		// One span for both lines either frees a row still due to pair or admits a change long past the drop.
		let engine = TestEngine::new();
		let mut op = join(30, Some(seconds(3_600)), None).with_drop(Some(seconds(20)), None);
		let mut txn = txn_at(&engine, 100);
		let stored = rows(&[7], &[42], at_millis(1_000_000));
		apply_left(&mut op, &mut txn, Diff::insert(stored.clone()));
		let group = group_of(&hash_of(&op, JoinSide::Left, &stored, 0));
		txn.set_flow_watermark(at_millis(2_800_000));

		let late = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[43], at_millis(2_770_000))));
		fire(&mut op, &mut txn, at_millis(2_800_000));
		let paired = insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(2_800_000)));

		assert!(late.is_empty(), "a change 30s behind the watermark is past the 20s drop, got {late:?}");
		assert_eq!(op.sealed_inserts.total(), 1, "the refused change must be counted");
		assert_eq!(op.seal_span(), Some(seconds(20)), "the hold is the drop, never the forget");
		assert!(!paired.is_empty(), "a stored row 30 minutes old must still pair inside its forget");
		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "and must not be freed by the drop");
		assert_eq!(
			join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
			Some(at_millis(4_600_001)),
			"the forget entry is event time + forget + the strict gate step"
		);

		fire(&mut op, &mut txn, at_millis(4_600_001));

		assert_eq!(
			side_rows(&op, &mut txn, group, JoinSide::Left),
			0,
			"the row is freed once its forget is due"
		);
	}

	#[test]
	fn a_side_with_only_a_drop_refuses_late_rows_and_never_arms_a_stored_row() {
		// A drop that also armed the forget pass would free rows the user never asked to forget.
		let engine = TestEngine::new();
		let mut op = join(31, None, None).with_drop(Some(seconds(20)), None);
		let mut txn = txn_at(&engine, 100);
		let stored = rows(&[7], &[42], at_millis(5_000));
		apply_left(&mut op, &mut txn, Diff::insert(stored.clone()));
		let group = group_of(&hash_of(&op, JoinSide::Left, &stored, 0));
		txn.set_flow_watermark(at_millis(30_000));

		let late = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[43], at_millis(5_000))));

		assert!(late.is_empty(), "a row 25s behind the watermark is past the 20s drop, got {late:?}");
		assert_eq!(op.sealed_inserts.total(), 1, "the refused row must be counted");
		assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "the stored row stays");
		assert_eq!(join_forget_of(&op, &mut txn, group, JoinSide::Left, 42), None, "no forget entry is armed");
		assert_eq!(armed_timers(&op, &mut txn), 0, "and no forget pass timer is armed");
	}
}
