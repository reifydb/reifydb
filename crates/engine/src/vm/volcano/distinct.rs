// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::{
	key::{encoded::EncodedKey, serializer::KeySerializer},
	row::{
		layout::{LayoutColumn, RowLayout},
		view::{Row, RowSlot},
	},
};
use reifydb_model::{
	error::diagnostic::{operation, query},
	interface::resolved::column::ResolvedColumn,
	value::key::extend_key,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment, value::value_type::ValueType};
use tracing::instrument;

use crate::vm::volcano::{
	query::{Next, QueryContext, QueryNode, charge_query_memory_bytes, pull},
	sort::sumtype_tag_position,
};

fn bind_keys(layout: &RowLayout, columns: &[ResolvedColumn]) -> Result<BoundKeys, ValueError> {
	if columns.is_empty() {
		return bind_all_columns(layout);
	}
	bind_named_columns(layout, columns)
}

fn bind_all_columns(layout: &RowLayout) -> Result<BoundKeys, ValueError> {
	let mut keys = Vec::new();
	for column in layout.columns() {
		add_column(&mut keys, column)?;
	}
	Ok(keys)
}

fn add_column(keys: &mut BoundKeys, column: &LayoutColumn) -> Result<(), ValueError> {
	if column.name.starts_with('#') {
		return Ok(());
	}
	let name = Fragment::internal(&column.name);
	add_key(keys, &name, column)
}

fn bind_named_columns(layout: &RowLayout, columns: &[ResolvedColumn]) -> Result<BoundKeys, ValueError> {
	let mut keys = Vec::new();
	for column in columns {
		add_named_column(&mut keys, layout, column)?;
	}
	Ok(keys)
}

fn add_named_column(keys: &mut BoundKeys, layout: &RowLayout, column: &ResolvedColumn) -> Result<(), ValueError> {
	let found = resolve_column(layout, column)?;
	let name = column.identifier();
	add_key(keys, name, found)
}

fn resolve_column<'a>(layout: &'a RowLayout, column: &ResolvedColumn) -> Result<&'a LayoutColumn, ValueError> {
	let index = layout
		.position(column.name())
		.or_else(|| sumtype_tag_position(layout, column.name()))
		.ok_or_else(|| error!(query::column_not_found(column.identifier().clone())))?;
	Ok(&layout.columns()[index])
}

fn add_key(keys: &mut BoundKeys, name: &Fragment, column: &LayoutColumn) -> Result<(), ValueError> {
	let key = distinct_key(name, column)?;
	keys.push(key);
	Ok(())
}

fn distinct_key(name: &Fragment, column: &LayoutColumn) -> Result<(RowSlot, ValueType), ValueError> {
	let ty = column.field_type.value_type.clone();
	if !ty.is_scalar() {
		return Err(error!(operation::distinct_key_unkeyable(name.clone(), ty)));
	}
	Ok((column.slot, ty))
}

type BoundKeys = Vec<(RowSlot, ValueType)>;

fn split_bound(bound: Result<BoundKeys, ValueError>) -> (BoundKeys, Option<ValueError>) {
	match bound {
		Ok(keys) => (keys, None),
		Err(error) => (Vec::new(), Some(error)),
	}
}

pub(crate) struct DistinctNode {
	input: Box<dyn QueryNode>,
	keys: Vec<(RowSlot, ValueType)>,
	unbound: Option<ValueError>,
	seen: HashSet<EncodedKey>,
	emitted: bool,
	charged: usize,
	total: usize,
}

impl DistinctNode {
	pub fn new(input: Box<dyn QueryNode>, columns: Vec<ResolvedColumn>) -> Result<Self, ValueError> {
		let layout = input.layout();
		let bound = bind_keys(layout, &columns);
		let (keys, unbound) = split_bound(bound);
		let seen = HashSet::new();
		let node = Self {
			input,
			keys,
			unbound,
			seen,
			emitted: false,
			charged: 0,
			total: 0,
		};
		Ok(node)
	}

	fn refuse_unbound<'a>(
		&mut self,
		error: ValueError,
		rx: &mut Transaction<'a>,
		context: &mut QueryContext,
	) -> Result<Next, ValueError> {
		loop {
			match self.input.next(rx, context)? {
				Next::Row(_) => {}
				Next::Done => return Err(error),
				Next::Pending(wait) => {
					self.unbound = Some(error);
					return Ok(Next::Pending(wait));
				}
			}
		}
	}

	fn read_distinct<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		context: &mut QueryContext,
	) -> Result<Next, ValueError> {
		while let Some(row) = pull!(self.input.next(rx, context)) {
			if self.is_unseen(&row)? {
				return Ok(Next::Row(row));
			}
		}
		Ok(Next::Done)
	}

	fn is_unseen(&mut self, row: &Row) -> Result<bool, ValueError> {
		if self.keys.is_empty() {
			return Ok(true);
		}
		let key = self.key(row)?;
		Ok(self.seen.insert(key))
	}

	fn charge(&mut self, row: &Row, context: &QueryContext) -> Result<(), ValueError> {
		self.emitted = true;
		self.total += row.charge_size();
		charge_query_memory_bytes(&context.memory, &mut self.charged, self.total)
	}

	fn key(&self, row: &Row) -> Result<EncodedKey, ValueError> {
		let mut key = KeySerializer::new();
		for (slot, key_type) in &self.keys {
			extend_key(&mut key, &row.value(*slot), key_type)?;
		}
		Ok(key.finish())
	}
}

impl QueryNode for DistinctNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::distinct::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return self.refuse_unbound(error, rx, ctx);
		}
		if self.keys.is_empty() && self.emitted {
			return Ok(Next::Done);
		}
		let Some(row) = pull!(self.read_distinct(rx, ctx)) else {
			return Ok(Next::Done);
		};
		self.charge(&row, ctx)?;
		let distinct = Some(row);
		Ok(distinct.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("DistinctNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
