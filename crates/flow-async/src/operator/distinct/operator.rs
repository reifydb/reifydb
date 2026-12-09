// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	mem::take,
	slice::from_ref,
	sync::Arc,
};

use indexmap::{IndexMap, IndexSet};
use reifydb_codec::{
	key::{decode_u64_asc, encode_u64_asc},
	row::{
		layout::RowLayout,
		operator::state::{OperatorState, decode},
		pod::EncodedPodRow,
		view::Row,
	},
};
use reifydb_core::{
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
	metrics::heap::{DropCounts, OperatorSample},
	value::batch::empty_batch,
};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_flow::{context::FlowContext, operator::source::decode_change};
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::row_number::RowNumber};
use tracing::instrument;

use crate::{
	error::FlowAsyncError,
	operator::{
		DERIVED_SYSTEM_COLUMNS, HostOperator,
		distinct::{
			process::Side,
			state::{DistinctEntry, DistinctLayout, DistinctState, SerializedRow},
		},
		drops::DropCounter,
		host::HostContext,
		state::sweep::sweep_all,
	},
};

const DROP_REASON: &str = "removes whose distinct entry was forgotten";

const CAPABILITIES: &[OperatorCapability] = OperatorCapability::STANDARD;

type DiffHashes = (Vec<Hash128>, Vec<Hash128>);

pub struct DistinctPlan {
	parent_layout: Option<RowLayout>,
	input_layout: Option<RowLayout>,
	pub(crate) operator: OperatorId,
	pub(crate) expressions: Vec<Expression>,
	pub(crate) routines: Routines,
	pub(crate) runtime_context: RuntimeContext,
	pub(crate) ctx: Arc<FlowContext>,
	pub(crate) dropped: DropCounter,
}

pub struct DistinctOperator {
	pub(crate) plan: DistinctPlan,
}

impl DistinctOperator {
	pub fn new(
		parent_layout: Option<RowLayout>,
		operator: OperatorId,
		expressions: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		Ok(Self {
			plan: DistinctPlan {
				input_layout: parent_layout.clone(),
				parent_layout,
				operator,
				expressions,
				routines,
				runtime_context,
				ctx,
				dropped: DropCounter::new(operator, DROP_REASON),
			},
		})
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.plan.input_layout = input_layout;
		self
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.plan
			.parent_layout
			.as_ref()
			.map(|layout| {
				RowLayout::new(layout.user_columns().cloned().collect())
					.with_system_columns(DERIVED_SYSTEM_COLUMNS)
			})
			.transpose()
	}
}

impl DistinctPlan {
	pub(crate) fn row_key(group: GroupId, row: RowNumber) -> GroupStateKey {
		OperatorStateKey::inner_encoded(group, KeyspaceId::DISTINCT_ENTRY, encode_u64_asc(row.0).to_vec())
	}

	pub(crate) fn layout_storage_key() -> GroupStateKey {
		GroupStateKey::root(KeyspaceId::DISTINCT_LAYOUT, vec![])
	}

	fn load_entries(
		host: &mut dyn HostContext,
		state: &mut DistinctState,
		groups: &HashMap<Hash128, GroupId>,
		ordered: &[Hash128],
	) -> Result<(), ValueError> {
		if ordered.is_empty() {
			return Ok(());
		}
		let hashes: HashMap<GroupId, Hash128> = groups.iter().map(|(hash, group)| (*group, *hash)).collect();
		let group_ids: Vec<GroupId> = ordered.iter().map(|hash| groups[hash]).collect();
		for (key, row) in sweep_all(host, &group_ids, KeyspaceMask::of([KeyspaceId::DISTINCT_ENTRY]))? {
			let Some((group, _, suffix)) = OperatorStateKey::decode_inner(key.as_encoded().as_bytes())
			else {
				return internal_err!("a distinct row carries no group");
			};
			let (Some(hash), Ok(order)) = (hashes.get(&group), <[u8; 8]>::try_from(suffix)) else {
				return internal_err!("a distinct row carries no row number");
			};
			let number = RowNumber(decode_u64_asc(order));
			let serialized: SerializedRow = decode(&row).map_err(|e| {
				ValueError::from(FlowAsyncError::Decode {
					state: "SerializedRow",
					cause: e.to_string(),
				})
			})?;
			host.state_classify(&key, Some(row.byte_size()));
			state.loaded.insert((*hash, number));
			state.entries
				.entry(*hash)
				.or_insert_with(|| DistinctEntry {
					rows: BTreeMap::new(),
				})
				.rows
				.insert(number, serialized);
		}
		Ok(())
	}

	fn decode_layout(row: Option<EncodedPodRow>) -> Result<DistinctLayout, ValueError> {
		match row {
			Some(row) => {
				if row.is_empty() {
					return Ok(DistinctLayout::new());
				}
				decode(&row).map_err(|e| {
					ValueError::from(FlowAsyncError::Decode {
						state: "DistinctLayout",
						cause: e.to_string(),
					})
				})
			}
			None => Ok(DistinctLayout::new()),
		}
	}

	fn persist(
		&self,
		host: &mut dyn HostContext,
		state: &mut DistinctState,
		groups: &HashMap<Hash128, GroupId>,
	) -> Result<(), ValueError> {
		let dirty: Vec<(Hash128, RowNumber)> = state.dirty.drain().collect();
		let mut sets = Vec::new();
		let mut removes = Vec::new();
		for (hash, number) in dirty {
			let key = Self::row_key(groups[&hash], number);
			let loaded = state.loaded.contains(&(hash, number));
			match state.entries.get(&hash).and_then(|entry| entry.rows.get(&number)) {
				Some(serialized) => {
					let row = serialized.encode_state().map_err(|e| {
						ValueError::from(FlowAsyncError::Encode {
							state: "SerializedRow",
							cause: e.to_string(),
						})
					})?;
					if !loaded {
						host.state_classify(&key, None);
					}
					sets.push((key, row));
				}
				None if loaded => removes.push(key),
				None => {}
			}
		}
		if take(&mut state.layout_changed) {
			let layout_row = state.layout.encode_state().map_err(|e| {
				ValueError::from(FlowAsyncError::Encode {
					state: "DistinctLayout",
					cause: e.to_string(),
				})
			})?;
			sets.push((Self::layout_storage_key(), layout_row));
		}
		host.state_set(sets)?;
		host.state_remove(&removes)?;
		let withdrawn: Vec<GroupId> = state.withdrawn.drain(..).collect();
		host.remove_row_number_for_group(&withdrawn)
	}

	fn bound<'a>(
		&self,
		cache: &'a mut Vec<(RowLayout, Vec<RowExpr>)>,
		layout: &RowLayout,
		statement: &StatementContext,
	) -> Result<Option<&'a [RowExpr]>, ValueError> {
		if self.expressions.is_empty() {
			return Ok(None);
		}
		let index = match cache.iter().position(|(known, _)| known == layout) {
			Some(index) => index,
			None => {
				let session = EvalContext {
					params: &self.ctx.params,
					symbols: &self.ctx.symbols,
					routines: &self.routines,
					runtime_context: &self.runtime_context,
					statement,
					identity: self.ctx.identity,
					batch: empty_batch(),
					row_count: 1,
					target: None,
					take: None,
				};
				let exprs = self
					.expressions
					.iter()
					.map(|expression| RowExpr::bind(expression, layout, &session))
					.collect::<Result<Vec<_>, ValueError>>()?;
				cache.push((layout.clone(), exprs));
				cache.len() - 1
			}
		};
		Ok(Some(&cache[index].1))
	}

	#[instrument(name = "flow::operator::distinct::batch_hashes", level = "trace", skip_all, fields(diffs = sides.len()))]
	fn batch_hashes(
		&self,
		sides: &[(Option<Side>, Option<Side>)],
		statement: &StatementContext,
	) -> Result<(Vec<Hash128>, Vec<DiffHashes>), ValueError> {
		let mut touched: Vec<Hash128> = Vec::new();
		let mut seen: HashSet<Hash128> = HashSet::new();
		let mut per_diff: Vec<DiffHashes> = Vec::with_capacity(sides.len());
		let mut cache: Vec<(RowLayout, Vec<RowExpr>)> = Vec::new();
		let mut fold = |hashes: &[Hash128], touched: &mut Vec<Hash128>| {
			for &hash in hashes {
				if seen.insert(hash) {
					touched.push(hash);
				}
			}
		};
		for (pre, post) in sides {
			let mut hashes = |side: &Option<Side>| match side {
				Some(side) => {
					let bound = self.bound(&mut cache, side.layout(), statement)?;
					self.compute_hashes(side, bound, statement)
				}
				None => Ok(Vec::new()),
			};
			let pre_hashes = hashes(pre)?;
			let post_hashes = hashes(post)?;
			fold(&pre_hashes, &mut touched);
			fold(&post_hashes, &mut touched);
			per_diff.push((pre_hashes, post_hashes));
		}
		Ok((touched, per_diff))
	}
}

fn side_of<'a>(layout: &RowLayout, rows: &'a [Row]) -> Result<Side<'a>, ValueError> {
	Side::new(rows_layout(layout, rows)?, rows)
}

impl HostOperator for DistinctOperator {
	fn id(&self) -> OperatorId {
		self.plan.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(DropCounts {
			removes_of_forgotten_distinct: Some(self.plan.dropped.total()),
			..DropCounts::default()
		}))
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let (layout, change) = match &self.plan.input_layout {
			Some(input) => decode_change(host, input, change)?,
			None if change.diffs.is_empty() => (RowLayout::empty(), change),
			None => return internal_err!("distinct {} has no input layout", self.plan.operator.0),
		};
		let output = self.output_layout()?;
		let output_layout = output.clone().unwrap_or_default();
		let plan = &self.plan;
		let operator_id = plan.operator;
		let statement = StatementContext {
			time: change.changed_at,
		};
		let mut sides: Vec<(Option<Side>, Option<Side>)> = Vec::with_capacity(change.diffs.len());
		for diff in change.diffs.iter() {
			let pre = diff.pre().map(|rows| side_of(&layout, rows)).transpose()?;
			let post = diff.post().map(|rows| side_of(&layout, rows)).transpose()?;
			sides.push((pre, post));
		}
		let (ordered, diff_hashes) = plan.batch_hashes(&sides, &statement)?;

		let groups: HashMap<Hash128, GroupId> =
			ordered.iter().map(|hash| (*hash, GroupId::hashed(*hash))).collect();
		let layout_key = DistinctPlan::layout_storage_key();
		let stored_layout = host.state_get(from_ref(&layout_key))?.pop().flatten();
		host.state_classify(&layout_key, stored_layout.as_ref().map(EncodedPodRow::byte_size));

		let mut state = DistinctState {
			entries: IndexMap::new(),
			layout: DistinctPlan::decode_layout(stored_layout)?,
			dirty: HashSet::new(),
			loaded: HashSet::new(),
			layout_changed: false,
			withdrawn: IndexSet::new(),
		};
		DistinctPlan::load_entries(host, &mut state, &groups, &ordered)?;

		let mut result: Vec<Diff> = Vec::new();
		for ((diff, (pre, post)), (pre_hashes, post_hashes)) in change.diffs.iter().zip(&sides).zip(diff_hashes)
		{
			let emitted = match (diff, pre, post) {
				(
					Diff::Insert {
						..
					},
					None,
					Some(post),
				) => plan.process_insert(host, &mut state, &groups, post, &post_hashes, &output_layout)?,
				(
					Diff::Update {
						..
					},
					Some(pre),
					Some(post),
				) => plan.process_update(
					host,
					&mut state,
					&groups,
					pre,
					post,
					(&pre_hashes, &post_hashes),
					&output_layout,
				)?,
				(
					Diff::Remove {
						..
					},
					Some(pre),
					None,
				) => plan.process_remove(host, &mut state, &groups, pre, &pre_hashes, &output_layout)?,
				_ => return internal_err!("distinct {} got a diff with missing sides", operator_id.0),
			};
			result.extend(emitted);
		}

		plan.persist(host, &mut state, &groups)?;

		if output.is_none() && !result.is_empty() {
			return internal_err!("rows from distinct {} have no output layout", operator_id.0);
		}
		Ok(Change::from_flow(operator_id, change.version, result, change.changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}
