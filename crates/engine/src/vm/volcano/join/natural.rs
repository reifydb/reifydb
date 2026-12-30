// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	mem,
	sync::Arc,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_flow::{pick::BoundPick, time_domain::JoinTime};
use reifydb_model::{common::JoinType, error::diagnostic::operation, internal_error};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment};
use tracing::instrument;

use super::common::{
	JoinKey, JoinMode, JoinShape, ensure_join_key_types, ensure_join_keyable, pick_match, split_bound, user_columns,
};
use crate::vm::volcano::query::{Drain, Next, QueryContext, QueryNode};

type KeyIndex = HashMap<EncodedKey, Vec<usize>>;

struct NaturalKeys {
	left: JoinKey,
	right: JoinKey,
}

impl NaturalKeys {
	fn list_matches(&self, table: &KeyIndex, row: &Row) -> Result<Vec<usize>, ValueError> {
		Ok(match self.left.encode(row)? {
			Some(key) => table.get(&key).cloned().unwrap_or_default(),
			None => Vec::new(),
		})
	}
}

struct Loaded {
	left: Vec<Row>,
	right: Vec<Row>,
	table: KeyIndex,
	left_index: usize,
	matches: Vec<usize>,
	next: usize,
}

pub struct NaturalJoinNode {
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,
	mode: JoinMode,
	shape: JoinShape,
	pick: Option<BoundPick>,
	keys: Option<NaturalKeys>,
	unbound: Option<ValueError>,
	left_rows: Drain,
	right_rows: Drain,
	loaded: Option<Loaded>,
	emitted: u64,
}

fn common_columns(left: &RowLayout, right: &RowLayout) -> Vec<(usize, usize)> {
	let right_user = user_columns(right);
	let mut common = Vec::new();
	for (left_index, left_column) in user_columns(left).iter().enumerate() {
		for (right_index, right_column) in right_user.iter().enumerate() {
			if left_column.name == right_column.name {
				common.push((left_index, right_index));
			}
		}
	}
	common
}

fn join_mode(join_type: JoinType) -> JoinMode {
	match join_type {
		JoinType::Left => JoinMode::Left,
		_ => JoinMode::Inner,
	}
}

fn list_shared_right(common: &[(usize, usize)]) -> Vec<usize> {
	common.iter().map(|(_, right_index)| *right_index).collect::<HashSet<_>>().into_iter().collect()
}

fn bind_keys(
	left: &RowLayout,
	right: &RowLayout,
	common: &[(usize, usize)],
	left_name: &Option<Fragment>,
	alias: &Option<Fragment>,
	fragment: &Fragment,
) -> Result<NaturalKeys, ValueError> {
	if common.is_empty() {
		let left_text = left_name.as_ref().map_or("the left input", |name| name.text());
		let right_text = alias.as_ref().map_or("the right input", |name| name.text());
		return Err(error!(operation::natural_join_no_shared_column(fragment.clone(), left_text, right_text)));
	}
	let left_indices: Vec<usize> = common.iter().map(|(left_index, _)| *left_index).collect();
	let right_indices: Vec<usize> = common.iter().map(|(_, right_index)| *right_index).collect();
	ensure_join_keyable(left, &left_indices, |_| fragment.clone())?;
	ensure_join_keyable(right, &right_indices, |_| fragment.clone())?;
	ensure_join_key_types(left, &left_indices, right, &right_indices, |_| fragment.clone())?;
	Ok(NaturalKeys {
		left: JoinKey::new(left, &left_indices),
		right: JoinKey::new(right, &right_indices),
	})
}

impl NaturalJoinNode {
	#[instrument(name = "volcano::join::natural::compile", level = "trace", skip_all)]
	pub(crate) fn new(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		join_type: JoinType,
		alias: Option<Fragment>,
		left_name: Option<Fragment>,
		fragment: Fragment,
		time: JoinTime,
		pick: Option<BoundPick>,
		_context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let mode = join_mode(join_type);
		let left_layout = left.layout();
		let right_layout = right.layout();
		let common = common_columns(left_layout, right_layout);
		let excluded = list_shared_right(&common);
		let shape = JoinShape::new(left_layout, right_layout, &alias, &excluded, mode, time)?;
		let keys = bind_keys(left_layout, right_layout, &common, &left_name, &alias, &fragment);
		let (keys, unbound) = split_bound(keys);
		let node = Self {
			left,
			right,
			mode,
			shape,
			pick,
			keys,
			unbound,
			left_rows: Drain::default(),
			right_rows: Drain::default(),
			loaded: None,
			emitted: 0,
		};
		Ok(node)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::natural::build")]
	fn load(&mut self) -> Result<Loaded, ValueError> {
		let left = self.left_rows.take();
		let right = self.right_rows.take();
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let keys = self
			.keys
			.as_ref()
			.ok_or_else(|| internal_error!("natural join pulled again after its bind error"))?;
		let mut table: KeyIndex = HashMap::new();
		for (index, row) in right.iter().enumerate() {
			if let Some(key) = keys.right.encode(row)? {
				table.entry(key).or_default().push(index);
			}
		}
		if let Some(pick) = &self.pick {
			for matches in table.values_mut() {
				*matches = pick_match(pick, &right, mem::take(matches))?;
			}
		}
		let matches = match left.first() {
			Some(row) => keys.list_matches(&table, row)?,
			None => Vec::new(),
		};
		Ok(Loaded {
			left,
			right,
			table,
			left_index: 0,
			matches,
			next: 0,
		})
	}

	fn load_sides(&mut self) -> Result<(), ValueError> {
		let loaded = self.load()?;
		self.loaded.replace(loaded);
		Ok(())
	}

	fn join_next(&mut self) -> Result<Option<Row>, ValueError> {
		let keys = self
			.keys
			.as_ref()
			.ok_or_else(|| internal_error!("natural join pulled again after its bind error"))?;
		let Some(loaded) = self.loaded.as_mut() else {
			return Ok(None);
		};
		while loaded.left_index < loaded.left.len() {
			let left = &loaded.left[loaded.left_index];
			if loaded.next < loaded.matches.len() {
				let right = &loaded.right[loaded.matches[loaded.next]];
				loaded.next += 1;
				self.emitted += 1;
				return Ok(Some(self.shape.join(left, Some(right), self.emitted)?));
			}
			let unmatched = self.mode == JoinMode::Left && loaded.matches.is_empty();
			let current = loaded.left_index;
			loaded.left_index += 1;
			loaded.next = 0;
			loaded.matches = match loaded.left.get(loaded.left_index) {
				Some(row) => keys.list_matches(&loaded.table, row)?,
				None => Vec::new(),
			};
			if unmatched {
				self.emitted += 1;
				return Ok(Some(self.shape.join(&loaded.left[current], None, self.emitted)?));
			}
		}
		Ok(None)
	}
}

impl QueryNode for NaturalJoinNode {
	fn layout(&self) -> &RowLayout {
		self.shape.layout()
	}

	#[instrument(name = "volcano::join::natural::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.loaded.is_none() {
			if let Some(wait) = self.left_rows.fill(&mut self.left, rx, ctx)? {
				return Ok(Next::Pending(wait));
			}
			if let Some(wait) = self.right_rows.fill(&mut self.right, rx, ctx)? {
				return Ok(Next::Pending(wait));
			}
			self.load_sides()?;
		}
		Ok(self.join_next()?.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("NaturalJoinNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.left.as_ref(), self.right.as_ref()]
	}
}
