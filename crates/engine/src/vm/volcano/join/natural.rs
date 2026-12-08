// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{common::JoinType, error::diagnostic::operation, internal_error};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment};
use tracing::instrument;

use super::common::{JoinKey, JoinMode, JoinShape, ensure_join_key_types, ensure_join_keyable, load_all, user_columns};
use crate::vm::volcano::query::{QueryContext, QueryNode};

type KeyIndex = HashMap<EncodedKey, Vec<usize>>;

struct NaturalKeys {
	left: JoinKey,
	right: JoinKey,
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
	keys: Option<NaturalKeys>,
	unbound: Option<ValueError>,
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
		_context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let mode = match join_type {
			JoinType::Left => JoinMode::Left,
			_ => JoinMode::Inner,
		};
		let common = common_columns(left.layout(), right.layout());
		let excluded: Vec<usize> = common
			.iter()
			.map(|(_, right_index)| *right_index)
			.collect::<HashSet<_>>()
			.into_iter()
			.collect();
		let shape = JoinShape::new(left.layout(), right.layout(), &alias, &excluded, mode)?;
		let (keys, unbound) =
			match bind_keys(left.layout(), right.layout(), &common, &left_name, &alias, &fragment) {
				Ok(keys) => (Some(keys), None),
				Err(error) => (None, Some(error)),
			};
		Ok(Self {
			left,
			right,
			mode,
			shape,
			keys,
			unbound,
			loaded: None,
			emitted: 0,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::natural::build")]
	fn load<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Loaded, ValueError> {
		let left = load_all(&mut self.left, rx, ctx)?;
		let right = load_all(&mut self.right, rx, ctx)?;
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
		let matches = match left.first() {
			Some(row) => Self::matches(&table, keys, row)?,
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

	fn matches(table: &KeyIndex, keys: &NaturalKeys, row: &Row) -> Result<Vec<usize>, ValueError> {
		Ok(match keys.left.encode(row)? {
			Some(key) => table.get(&key).cloned().unwrap_or_default(),
			None => Vec::new(),
		})
	}
}

impl QueryNode for NaturalJoinNode {
	fn layout(&self) -> &RowLayout {
		self.shape.layout()
	}

	#[instrument(name = "volcano::join::natural::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.loaded.is_none() {
			self.loaded = Some(self.load(rx, ctx)?);
		}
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
				Some(row) => Self::matches(&loaded.table, keys, row)?,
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
