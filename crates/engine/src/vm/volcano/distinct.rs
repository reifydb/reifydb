// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::{
	key::{encoded::EncodedKey, serializer::KeySerializer},
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
};
use reifydb_core::{
	error::diagnostic::{operation, query},
	interface::resolved::column::ResolvedColumn,
	value::column::key::extend_key,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::value_type::{ValueType, field::FieldType},
};
use tracing::instrument;

use crate::vm::volcano::{
	query::{QueryContext, QueryNode, charge_query_memory_bytes},
	sort::{column_type, sumtype_tag_position},
};

fn distinct_key(name: &Fragment, slot: RowSlot, field_type: &FieldType) -> Result<(RowSlot, ValueType), ValueError> {
	let ty = column_type(field_type);
	if !ty.is_scalar() {
		return Err(error!(operation::distinct_key_unkeyable(name.clone(), ty)));
	}
	Ok((slot, ty.inner_type().clone()))
}

fn bind_keys(layout: &RowLayout, columns: &[ResolvedColumn]) -> Result<Vec<(RowSlot, ValueType)>, ValueError> {
	if columns.is_empty() {
		return layout
			.columns()
			.iter()
			.filter(|column| !column.name.starts_with('#'))
			.map(|column| distinct_key(&Fragment::internal(&column.name), column.slot, &column.field_type))
			.collect();
	}
	columns.iter()
		.map(|column| {
			let index = layout
				.position(column.name())
				.or_else(|| sumtype_tag_position(layout, column.name()))
				.ok_or_else(|| error!(query::column_not_found(column.identifier().clone())))?;
			let found = &layout.columns()[index];
			distinct_key(column.identifier(), found.slot, &found.field_type)
		})
		.collect()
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
		let (keys, unbound) = match bind_keys(input.layout(), &columns) {
			Ok(keys) => (keys, None),
			Err(error) => (Vec::new(), Some(error)),
		};
		Ok(Self {
			input,
			keys,
			unbound,
			seen: HashSet::new(),
			emitted: false,
			charged: 0,
			total: 0,
		})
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
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			while self.input.next(rx, ctx)?.is_some() {}
			return Err(error);
		}
		if self.keys.is_empty() && self.emitted {
			return Ok(None);
		}
		while let Some(row) = self.input.next(rx, ctx)? {
			if !self.keys.is_empty() {
				let key = self.key(&row)?;
				if !self.seen.insert(key) {
					continue;
				}
			}
			self.emitted = true;
			self.total += row.charge_size();
			charge_query_memory_bytes(&ctx.memory, &mut self.charged, self.total)?;
			return Ok(Some(row));
		}
		Ok(None)
	}
}
