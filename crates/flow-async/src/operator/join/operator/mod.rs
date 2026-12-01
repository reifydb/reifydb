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
mod tests;
