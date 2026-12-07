// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod equi;
pub(crate) mod probe;

use std::collections::HashMap;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_row::{RowConverter, Rows};
use reifydb_core::{
	error::diagnostic::query::column_not_found,
	expression::Expression,
	value::{
		batch::{empty_batch, select::head},
		column::headers::ColumnHeaders,
	},
};
use reifydb_evaluate::tree::ResolvedExpr;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	value::{system_columns::user_columns, value_type::ValueType},
};
use tracing::instrument;

use super::common::{
	JoinContext, JoinSlot, ensure_join_keyable, eval_join_condition, join_key_types, load_and_merge_all,
	materialize_join, resolve_column_names, user_key_columns, user_row, user_views,
};
use crate::vm::volcano::{
	join::hash::{
		equi::EquiJoinAnalysis,
		probe::{ProbeSlot, key_table, matches_for_probe_row, picked, probe_key_rows, split_key_names},
	},
	key_rows::key_types,
	query::{QueryContext, QueryNode},
};

fn key_index(columns: &RecordBatch, (name, fragment): &(String, Fragment)) -> Result<usize, ValueError> {
	user_columns(columns)
		.position(|(field, _)| field.name() == name)
		.ok_or_else(|| error!(column_not_found(fragment.clone())))
}

#[derive(Clone, Copy, PartialEq)]
enum HashJoinMode {
	Inner,
	Left,
}

type KeyTable = HashMap<Box<[u8]>, Vec<usize>>;

struct HashJoinState {
	build_columns: RecordBatch,
	key_types: Vec<ValueType>,
	converter: Option<RowConverter>,
	hash_table: KeyTable,
	resolved_names: Vec<String>,
	probe_shell: RecordBatch,
	right_key_indices: Vec<usize>,
	left_key_indices: Vec<usize>,

	probe_batch: Option<RecordBatch>,
	probe_keys: Option<(Rows, Vec<ArrayRef>)>,
	probe_row_idx: usize,
	current_matches: Vec<usize>,
	current_match_idx: usize,
	current_row_matched: bool,
	probe_exhausted: bool,
	emitted: u64,

	lowered_residual: Vec<ResolvedExpr>,
}

pub(crate) struct HashJoinNode {
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,

	left_keys: Vec<(String, Fragment)>,
	right_keys: Vec<(String, Fragment)>,
	residual: Vec<Expression>,
	alias: Option<Fragment>,
	mode: HashJoinMode,

	headers: Option<ColumnHeaders>,
	context: JoinContext,

	state: Option<HashJoinState>,
}

impl HashJoinNode {
	pub(crate) fn new_inner(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
	) -> Self {
		let (left_keys, right_keys) = split_key_names(&analysis.equi_keys);
		Self {
			left,
			right,
			left_keys,
			right_keys,
			residual: analysis.residual,
			alias,
			mode: HashJoinMode::Inner,
			headers: None,
			context: JoinContext::new(),
			state: None,
		}
	}

	pub(crate) fn new_left(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
	) -> Self {
		let (left_keys, right_keys) = split_key_names(&analysis.equi_keys);
		Self {
			left,
			right,
			left_keys,
			right_keys,
			residual: analysis.residual,
			alias,
			mode: HashJoinMode::Left,
			headers: None,
			context: JoinContext::new(),
			state: None,
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::materialize")]
	fn materialize(
		state: &mut HashJoinState,
		probe_slots: &[ProbeSlot],
		build_picks: &[Option<usize>],
	) -> Result<RecordBatch, ValueError> {
		let slots: Vec<JoinSlot<'_>> = if probe_slots.is_empty() {
			vec![JoinSlot {
				columns: &state.probe_shell,
				picks: &[],
			}]
		} else {
			probe_slots
				.iter()
				.map(|slot| JoinSlot {
					columns: &slot.columns,
					picks: &slot.picks,
				})
				.collect()
		};
		let columns = materialize_join(
			&state.resolved_names,
			&slots,
			&state.build_columns,
			&[],
			build_picks,
			state.emitted,
		)?;
		state.emitted += columns.num_rows() as u64;
		Ok(columns)
	}

	fn resolve_without_probe(alias: &Option<Fragment>, state: &mut HashJoinState) {
		if state.resolved_names.is_empty() {
			let empty_left = empty_batch();
			let resolved = resolve_column_names(&empty_left, &state.build_columns, alias, None);
			state.resolved_names = resolved.qualified_names;
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::build")]
	fn build<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<(), ValueError> {
		let build_columns = load_and_merge_all(&mut self.right, rx, ctx)?;

		let right_key_indices: Vec<usize> = if user_columns(&build_columns).next().is_none() {
			Vec::new()
		} else {
			self.right_keys
				.iter()
				.map(|key| key_index(&build_columns, key))
				.collect::<Result<_, ValueError>>()?
		};
		ensure_join_keyable(&user_views(&build_columns)?, &right_key_indices, |key| {
			self.right_keys[key].1.clone()
		})?;

		let key_types = key_types(&user_key_columns(&build_columns, &right_key_indices))?;
		let (converter, hash_table) = key_table(&build_columns, &right_key_indices, &key_types)?;

		let lowered_residual: Vec<ResolvedExpr> =
			self.residual.iter().map(|e| ResolvedExpr::new(e.clone(), "join_residual")).collect();

		self.state = Some(HashJoinState {
			build_columns,
			key_types,
			converter,
			hash_table,
			resolved_names: Vec::new(),
			probe_shell: empty_batch(),
			right_key_indices,
			left_key_indices: Vec::new(),
			probe_batch: None,
			probe_keys: None,
			probe_row_idx: 0,
			current_matches: Vec::new(),
			current_match_idx: 0,
			current_row_matched: false,
			probe_exhausted: false,
			emitted: 0,
			lowered_residual,
		});

		Ok(())
	}
}

impl QueryNode for HashJoinNode {
	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::initialize")]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		self.context.set(ctx);
		self.left.initialize(rx, ctx)?;
		self.right.initialize(rx, ctx)?;
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::next")]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		reifydb_assertions! {
			assert!(self.context.is_initialized(), "HashJoinNode::next() called before initialize()");
		}

		if self.state.is_none() {
			self.build(rx, ctx)?;
		}

		let batch_size = ctx.batch_size as usize;
		let stored_ctx = self.context.get().clone();

		let mut state = self.state.take().unwrap();

		if state.probe_exhausted && state.probe_batch.is_none() {
			if self.headers.is_some() {
				self.state = Some(state);
				return Ok(None);
			}
			Self::resolve_without_probe(&self.alias, &mut state);
			let columns = Self::materialize(&mut state, &[], &[])?;
			self.headers = Some(ColumnHeaders::from_batch(&columns));
			self.state = Some(state);
			return Ok(Some(columns));
		}

		let mut probe_slots: Vec<ProbeSlot> = Vec::new();
		let mut build_picks: Vec<Option<usize>> = Vec::new();

		if let Some(batch) = state.probe_batch.as_ref() {
			probe_slots.push(ProbeSlot {
				columns: batch.clone(),
				picks: Vec::new(),
			});
		}

		let resolve_names_and_indices = |state: &mut HashJoinState,
		                                 probe: &RecordBatch,
		                                 left_keys: &[(String, Fragment)]|
		 -> Result<(), ValueError> {
			if state.resolved_names.is_empty() {
				let resolved = resolve_column_names(probe, &state.build_columns, &self.alias, None);
				state.resolved_names = resolved.qualified_names;
				state.probe_shell = head(probe, 0);
			}
			if state.left_key_indices.is_empty() {
				state.left_key_indices = left_keys
					.iter()
					.map(|key| key_index(probe, key))
					.collect::<Result<_, ValueError>>()?;
			}
			Ok(())
		};

		while build_picks.len() < batch_size {
			if state.probe_batch.is_none() {
				if state.probe_exhausted {
					break;
				}
				match self.left.next(rx, ctx)? {
					Some(batch) => {
						resolve_names_and_indices(&mut state, &batch, &self.left_keys)?;
						let probe_views = user_views(&batch)?;
						ensure_join_keyable(&probe_views, &state.left_key_indices, |key| {
							self.left_keys[key].1.clone()
						})?;
						let targets = join_key_types(
							&probe_views,
							&state.left_key_indices,
							&user_views(&state.build_columns)?,
							&state.right_key_indices,
							|key| self.left_keys[key].1.clone(),
						)?;
						drop(probe_views);
						if targets != state.key_types {
							let (converter, hash_table) = key_table(
								&state.build_columns,
								&state.right_key_indices,
								&targets,
							)?;
							state.converter = converter;
							state.hash_table = hash_table;
							state.key_types = targets;
						}
						state.probe_batch = Some(batch);
						state.probe_row_idx = 0;

						let probe = state.probe_batch.as_ref().unwrap();
						if probe.num_rows() == 0 {
							state.probe_batch = None;
							continue;
						}
						probe_slots.push(ProbeSlot {
							columns: probe.clone(),
							picks: Vec::new(),
						});
						state.probe_keys = probe_key_rows(
							state.converter.as_ref(),
							probe,
							&state.left_key_indices,
							&state.key_types,
						)?;
						state.current_matches = matches_for_probe_row(
							&state.hash_table,
							state.probe_keys.as_ref(),
							0,
						);
						state.current_match_idx = 0;
						state.current_row_matched = false;
					}
					None => {
						state.probe_exhausted = true;
						break;
					}
				}
			}

			let probe = state.probe_batch.as_ref().unwrap();
			let probe_row_count = probe.num_rows();

			if state.current_match_idx >= state.current_matches.len() {
				if self.mode == HashJoinMode::Left && !state.current_row_matched {
					picked(&mut probe_slots).push(state.probe_row_idx);
					build_picks.push(None);
				}

				state.probe_row_idx += 1;
				if state.probe_row_idx >= probe_row_count {
					state.probe_batch = None;
					continue;
				}

				state.current_matches = matches_for_probe_row(
					&state.hash_table,
					state.probe_keys.as_ref(),
					state.probe_row_idx,
				);
				state.current_match_idx = 0;
				state.current_row_matched = false;
				continue;
			}

			let build_idx = state.current_matches[state.current_match_idx];
			state.current_match_idx += 1;

			if !state.lowered_residual.is_empty() {
				let probe_views = user_views(probe)?;
				let build_views = user_views(&state.build_columns)?;
				let left_row = user_row(&probe_views, state.probe_row_idx);
				let right_row = user_row(&build_views, build_idx);
				if !eval_join_condition(
					&state.lowered_residual,
					&probe_views,
					&build_views,
					&left_row,
					&right_row,
					&self.alias,
					&stored_ctx,
				)? {
					continue;
				}
			}

			state.current_row_matched = true;
			picked(&mut probe_slots).push(state.probe_row_idx);
			build_picks.push(Some(build_idx));
		}

		self.state = Some(state);

		if build_picks.is_empty() {
			if self.headers.is_some() {
				return Ok(None);
			}
			let Some(state) = self.state.as_mut() else {
				return Ok(None);
			};
			Self::resolve_without_probe(&self.alias, state);
			let columns = Self::materialize(state, &probe_slots, &build_picks)?;
			self.headers = Some(ColumnHeaders::from_batch(&columns));
			return Ok(Some(columns));
		}

		let state = self.state.as_mut().unwrap();
		let columns = Self::materialize(state, &probe_slots, &build_picks)?;

		self.headers = Some(ColumnHeaders::from_batch(&columns));
		Ok(Some(columns))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		self.headers.clone()
	}
}
