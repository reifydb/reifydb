// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod equi;
pub(crate) mod probe;

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		layout::{LayoutColumn, RowLayout, names::NameLookup},
		view::Row,
	},
};
use reifydb_flow::{pick::BoundPick, time_domain::JoinTime};
use reifydb_model::{error::diagnostic::query::column_not_found, internal_error};
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_rql_expression::Expression;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::value_type::field::{FieldType, enum_position},
};
use tracing::instrument;

use super::common::{
	JoinCondition, JoinKey, JoinMode, JoinShape, ensure_join_key_types, ensure_join_keyable, list_passing,
	pick_match, split_bound, user_columns,
};
use crate::vm::volcano::{
	join::hash::{
		equi::{EquiJoinAnalysis, EquiKeyPair},
		probe::split_key_names,
	},
	query::{Drain, Next, QueryContext, QueryNode, eval_context_from_query, pull},
};

type KeyTable = HashMap<EncodedKey, Vec<usize>>;

struct KeySide<'a> {
	layout: &'a RowLayout,
	names: &'a [(String, Fragment)],
	indices: Vec<usize>,
}

impl<'a> KeySide<'a> {
	fn bind_right(layout: &'a RowLayout, names: &'a [(String, Fragment)]) -> Result<Self, ValueError> {
		let user = user_columns(layout);
		if user.is_empty() {
			return Self::bind_nothing(layout, names);
		}
		Self::bind(layout, names)
	}

	fn bind_nothing(layout: &'a RowLayout, names: &'a [(String, Fragment)]) -> Result<Self, ValueError> {
		Ok(Self {
			layout,
			names,
			indices: Vec::new(),
		})
	}

	fn bind(layout: &'a RowLayout, names: &'a [(String, Fragment)]) -> Result<Self, ValueError> {
		let user = user_columns(layout);
		let known = NameLookup::new(user.iter().map(|column| column.name.as_str()));
		let indices = names
			.iter()
			.map(|(name, fragment)| {
				known.first(name)
					.or_else(|| enum_position(user_fields(&user), |column| column == name))
					.ok_or_else(|| error!(column_not_found(fragment.clone())))
			})
			.collect::<Result<_, ValueError>>()?;
		Ok(Self {
			layout,
			names,
			indices,
		})
	}

	fn refuse_unkeyable(&self) -> Result<(), ValueError> {
		ensure_join_keyable(self.layout, &self.indices, |key| self.names[key].1.clone())
	}

	fn refuse_mismatch(&self, right: &KeySide<'_>) -> Result<(), ValueError> {
		ensure_join_key_types(self.layout, &self.indices, right.layout, &right.indices, |key| {
			self.names[key].1.clone()
		})
	}

	fn build_key(&self) -> JoinKey {
		JoinKey::new(self.layout, &self.indices)
	}
}

fn user_fields<'a>(user: &'a [&LayoutColumn]) -> impl Iterator<Item = (&'a str, &'a FieldType)> {
	user.iter().map(|column| (column.name.as_str(), &column.field_type))
}

fn bind_keys(left: &RowLayout, right: &RowLayout, equi_keys: &[EquiKeyPair]) -> Result<(JoinKey, JoinKey), ValueError> {
	let (left_keys, right_keys) = split_key_names(equi_keys);
	let right = KeySide::bind_right(right, &right_keys)?;
	right.refuse_unkeyable()?;
	let left = KeySide::bind(left, &left_keys)?;
	left.refuse_unkeyable()?;
	left.refuse_mismatch(&right)?;
	let left = left.build_key();
	let right = right.build_key();
	let keys = (left, right);
	Ok(keys)
}

fn bind_residual(residual: &[Expression], shape: &JoinShape, context: &QueryContext) -> JoinCondition {
	let eval = eval_context_from_query(context);
	JoinCondition::new(
		residual.iter().map(|expression| RowExpr::bind(expression, shape.condition(), &eval)).collect(),
	)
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
	pick: Option<BoundPick>,
	keys: Option<(JoinKey, JoinKey)>,
	unbound: Option<ValueError>,
	residual: JoinCondition,
	right_rows: Drain,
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
		time: JoinTime,
		pick: Option<BoundPick>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		Self::new(left, right, analysis, alias, time, pick, context, JoinMode::Inner)
	}

	pub(crate) fn new_left(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
		time: JoinTime,
		pick: Option<BoundPick>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		Self::new(left, right, analysis, alias, time, pick, context, JoinMode::Left)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::compile")]
	fn new(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		analysis: EquiJoinAnalysis,
		alias: Option<Fragment>,
		time: JoinTime,
		pick: Option<BoundPick>,
		context: Arc<QueryContext>,
		mode: JoinMode,
	) -> Result<Self, ValueError> {
		let left_layout = left.layout();
		let right_layout = right.layout();
		let excluded = Vec::new();
		let shape = JoinShape::new(left_layout, right_layout, &alias, &excluded, mode, time)?;
		let keys = bind_keys(left_layout, right_layout, &analysis.equi_keys);
		let (keys, unbound) = split_bound(keys);
		let residual = bind_residual(&analysis.residual, &shape, &context);
		let node = Self {
			left,
			right,
			mode,
			shape,
			pick,
			keys,
			unbound,
			residual,
			right_rows: Drain::default(),
			build: None,
			probe: None,
			emitted: 0,
		};
		Ok(node)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::build")]
	fn build(&mut self) -> Result<Build, ValueError> {
		let rows = self.right_rows.take();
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

	fn load_build(&mut self) -> Result<(), ValueError> {
		let build = self.build()?;
		self.build.replace(build);
		Ok(())
	}

	fn join_next(&mut self, rx: &mut Transaction<'_>, context: &mut QueryContext) -> Result<Next, ValueError> {
		loop {
			if let Some(mut probe) = self.probe.take() {
				let build = self.build.as_ref().ok_or_else(|| {
					internal_error!("hash join probes before its build side is loaded")
				})?;
				while probe.next < probe.matches.len() {
					let right = &build.rows[probe.matches[probe.next]];
					probe.next += 1;
					let joined = self.shape.join(&probe.row, Some(right), self.emitted + 1)?;
					if !self.residual.is_empty()
						&& !self.residual.holds(&joined, &context.statement)?
					{
						continue;
					}
					probe.matched = true;
					self.emitted += 1;
					self.probe = Some(probe);
					return Ok(Next::Row(joined));
				}
				if self.mode == JoinMode::Left && !probe.matched {
					self.emitted += 1;
					return Ok(Next::Row(self.shape.join(&probe.row, None, self.emitted)?));
				}
			}
			let Some(row) = pull!(self.left.next(rx, context)) else {
				return Ok(Next::Done);
			};
			let build = self
				.build
				.as_ref()
				.ok_or_else(|| internal_error!("hash join probes before its build side is loaded"))?;
			let (left_key, _) = self
				.keys
				.as_ref()
				.ok_or_else(|| internal_error!("hash join pulled again after its bind error"))?;
			let matches = build.list_matches(left_key.encode(&row)?);
			let matches = match &self.pick {
				Some(pick) => {
					let passing = list_passing(
						&self.shape,
						&mut self.residual,
						&row,
						&build.rows,
						matches,
						&context.statement,
					)?;
					pick_match(pick, &build.rows, passing)?
				}
				None => matches,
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

impl Build {
	fn list_matches(&self, key: Option<EncodedKey>) -> Vec<usize> {
		match key {
			Some(key) => self.table.get(&key).cloned().unwrap_or_default(),
			None => Vec::new(),
		}
	}
}

impl QueryNode for HashJoinNode {
	fn layout(&self) -> &RowLayout {
		self.shape.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::hash::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.build.is_none() {
			if let Some(wait) = self.right_rows.fill(&mut self.right, rx, ctx)? {
				return Ok(Next::Pending(wait));
			}
			self.load_build()?;
		}
		self.join_next(rx, ctx)
	}

	fn describe(&self) -> (&'static str, String) {
		("HashJoinNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.left.as_ref(), self.right.as_ref()]
	}
}
