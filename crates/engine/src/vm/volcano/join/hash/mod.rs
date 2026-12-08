// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod equi;
pub(crate) mod probe;

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{error::diagnostic::query::column_not_found, internal_error};
use reifydb_evaluate::tree::row::RowExpr;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment};
use tracing::instrument;

use super::common::{
	JoinCondition, JoinKey, JoinMode, JoinShape, ensure_join_key_types, ensure_join_keyable, load_all, user_columns,
};
use crate::vm::volcano::{
	join::hash::{equi::EquiJoinAnalysis, probe::split_key_names},
	query::{QueryContext, QueryNode, eval_context_from_query},
};

type KeyTable = HashMap<EncodedKey, Vec<usize>>;

fn key_index(layout: &RowLayout, (name, fragment): &(String, Fragment)) -> Result<usize, ValueError> {
	user_columns(layout)
		.iter()
		.position(|column| &column.name == name)
		.ok_or_else(|| error!(column_not_found(fragment.clone())))
}

fn bind_keys(
	left: &RowLayout,
	right: &RowLayout,
	left_keys: &[(String, Fragment)],
	right_keys: &[(String, Fragment)],
) -> Result<(JoinKey, JoinKey), ValueError> {
	let right_indices: Vec<usize> = match user_columns(right).is_empty() {
		true => Vec::new(),
		false => right_keys.iter().map(|key| key_index(right, key)).collect::<Result<_, ValueError>>()?,
	};
	ensure_join_keyable(right, &right_indices, |key| right_keys[key].1.clone())?;
	let left_indices: Vec<usize> =
		left_keys.iter().map(|key| key_index(left, key)).collect::<Result<_, ValueError>>()?;
	ensure_join_keyable(left, &left_indices, |key| left_keys[key].1.clone())?;
	ensure_join_key_types(left, &left_indices, right, &right_indices, |key| left_keys[key].1.clone())?;
	Ok((JoinKey::new(left, &left_indices), JoinKey::new(right, &right_indices)))
}

struct Probe {
	row: Row,
	matches: Vec<usize>,
	next: usize,
	matched: bool,
}

struct Build {
	rows: Vec<Row>,
	table: KeyTable,
}

pub(crate) struct HashJoinNode {
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,
	mode: JoinMode,
	shape: JoinShape,
	keys: Option<(JoinKey, JoinKey)>,
	unbound: Option<ValueError>,
	residual: JoinCondition,
	build: Option<Build>,
	probe: Option<Probe>,
	emitted: u64,
}

impl HashJoinNode {
	pub(crate) fn new_inner(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		Self::new(left, right, analysis, alias, context, JoinMode::Inner)
	}

	pub(crate) fn new_left(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		Self::new(left, right, analysis, alias, context, JoinMode::Left)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::compile")]
	fn new(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
		context: Arc<QueryContext>,
		mode: JoinMode,
	) -> Result<Self, ValueError> {
		let (left_keys, right_keys) = split_key_names(&analysis.equi_keys);
		let shape = JoinShape::new(left.layout(), right.layout(), &alias, &[], mode)?;
		let (keys, unbound) = match bind_keys(left.layout(), right.layout(), &left_keys, &right_keys) {
			Ok(keys) => (Some(keys), None),
			Err(error) => (None, Some(error)),
		};
		let eval = eval_context_from_query(&context);
		let residual = JoinCondition::new(
			analysis.residual
				.iter()
				.map(|expression| RowExpr::bind(expression, shape.condition(), &eval))
				.collect(),
		);
		Ok(Self {
			left,
			right,
			mode,
			shape,
			keys,
			unbound,
			residual,
			build: None,
			probe: None,
			emitted: 0,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::build")]
	fn build<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Build, ValueError> {
		let rows = load_all(&mut self.right, rx, ctx)?;
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let (_, right_key) = self
			.keys
			.as_ref()
			.ok_or_else(|| internal_error!("hash join pulled again after its bind error"))?;
		let mut table: KeyTable = HashMap::new();
		if !user_columns(self.right.layout()).is_empty() {
			for (index, row) in rows.iter().enumerate() {
				if let Some(key) = right_key.encode(row)? {
					table.entry(key).or_default().push(index);
				}
			}
		}
		Ok(Build {
			rows,
			table,
		})
	}
}

impl QueryNode for HashJoinNode {
	fn layout(&self) -> &RowLayout {
		self.shape.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.build.is_none() {
			self.build = Some(self.build(rx, ctx)?);
		}
		loop {
			if let Some(mut probe) = self.probe.take() {
				let build = self.build.as_ref().ok_or_else(|| {
					internal_error!("hash join probes before its build side is loaded")
				})?;
				while probe.next < probe.matches.len() {
					let right = &build.rows[probe.matches[probe.next]];
					probe.next += 1;
					let joined = self.shape.join(&probe.row, Some(right), self.emitted + 1)?;
					if !self.residual.is_empty() && !self.residual.holds(&joined, &ctx.statement)? {
						continue;
					}
					probe.matched = true;
					self.emitted += 1;
					self.probe = Some(probe);
					return Ok(Some(joined));
				}
				if self.mode == JoinMode::Left && !probe.matched {
					self.emitted += 1;
					return Ok(Some(self.shape.join(&probe.row, None, self.emitted)?));
				}
			}
			let Some(row) = self.left.next(rx, ctx)? else {
				return Ok(None);
			};
			let build = self
				.build
				.as_ref()
				.ok_or_else(|| internal_error!("hash join probes before its build side is loaded"))?;
			let (left_key, _) = self
				.keys
				.as_ref()
				.ok_or_else(|| internal_error!("hash join pulled again after its bind error"))?;
			let matches = match left_key.encode(&row)? {
				Some(key) => build.table.get(&key).cloned().unwrap_or_default(),
				None => Vec::new(),
			};
			self.probe = Some(Probe {
				row,
				matches,
				next: 0,
				matched: false,
			});
		}
	}
}
