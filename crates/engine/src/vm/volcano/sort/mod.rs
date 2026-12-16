// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::vec::IntoIter;

use reifydb_codec::{
	key::{encoded::EncodedKey, serializer::KeySerializer, value::extend_value_with_direction},
	row::{
		layout::{LayoutColumn, RowLayout},
		view::{Row, RowSlot},
	},
};
use reifydb_core::{
	error::diagnostic::{operation, query},
	internal_error,
	sort::{SortDirection, SortKey},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	return_error,
	value::{Value, sumtype::SumTypeId, system_columns::SystemColumn, value_type::ValueType},
};
use tracing::instrument;

use crate::vm::{
	services::Services,
	volcano::query::{QueryContext, QueryNode, charge_query_memory_bytes},
};

struct OrderKey {
	slot: RowSlot,
	key_type: ValueType,
	direction: SortDirection,
	sumtype: Option<SumTypeId>,
}

pub(crate) struct OrderKeys {
	keys: Vec<OrderKey>,
	ranks: Option<Vec<Option<[u8; 256]>>>,
}

impl OrderKeys {
	pub(crate) fn bind(layout: &RowLayout, by: &[SortKey]) -> Result<Self, ValueError> {
		let count = by.len();
		let mut keys = Vec::with_capacity(count);
		for key in by {
			bind_key(&mut keys, key, layout)?;
		}
		let bound = Self {
			keys,
			ranks: None,
		};
		Ok(bound)
	}

	pub(crate) fn load_ranks(&mut self, services: &Services, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		if self.ranks.is_some() {
			return Ok(());
		}
		let mut ranks = Vec::with_capacity(self.keys.len());
		for key in &self.keys {
			let Some(id) = key.sumtype else {
				ranks.push(None);
				continue;
			};
			let sumtype = services.catalog.get_sumtype(rx, id)?;
			let mut names: Vec<(&str, u8)> =
				sumtype.variants.iter().map(|variant| (variant.name.as_str(), variant.tag)).collect();
			names.sort();
			let mut rank = [0u8; 256];
			for (index, (_, tag)) in names.iter().enumerate() {
				rank[usize::from(*tag)] = index as u8;
			}
			ranks.push(Some(rank));
		}
		self.ranks = Some(ranks);
		Ok(())
	}

	pub(crate) fn encode(&self, row: &Row) -> Result<EncodedKey, ValueError> {
		let mut encoded = KeySerializer::new();
		for (position, key) in self.keys.iter().enumerate() {
			let rank = self.ranks.as_ref().and_then(|ranks| ranks[position].as_ref());
			let value = match (rank, row.value(key.slot)) {
				(Some(rank), Value::Uint8(tag)) => Value::Uint8(rank[usize::from(tag)]),
				(_, value) => value,
			};
			extend_value_with_direction(&mut encoded, &value, &key.key_type, key.direction.clone().into())?;
		}
		Ok(encoded.finish())
	}
}

fn bind_key(keys: &mut Vec<OrderKey>, key: &SortKey, layout: &RowLayout) -> Result<(), ValueError> {
	let name = key.column.text();
	let Some(index) = resolve_layout_column(layout, name) else {
		return_error!(query::column_not_found(key.column.clone()));
	};
	let columns = layout.columns();
	let bound = build_key(key, &columns[index])?;
	keys.push(bound);
	Ok(())
}

fn build_key(key: &SortKey, column: &LayoutColumn) -> Result<OrderKey, ValueError> {
	let ty = column.field_type.value_type.clone();
	if !column.name.starts_with('#') && !ty.is_scalar() {
		return Err(error!(operation::sort_key_not_orderable(key.column.clone(), ty)));
	}
	Ok(OrderKey {
		slot: column.slot,
		key_type: ty,
		direction: key.direction.clone(),
		sumtype: column.field_type.sumtype,
	})
}

pub(crate) fn resolve_layout_column(layout: &RowLayout, name: &str) -> Option<usize> {
	let system = system_position(layout, name);
	if system.is_some() {
		return system;
	}
	let named = layout.position(name);
	if named.is_some() {
		return named;
	}
	sumtype_tag_position(layout, name)
}

fn system_position(layout: &RowLayout, name: &str) -> Option<usize> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	SystemColumn::ALL
		.into_iter()
		.find(|column| &column.name()[1..] == bare)
		.and_then(|column| layout.position(column.name()))
}

pub(crate) fn sumtype_tag_position(layout: &RowLayout, name: &str) -> Option<usize> {
	let tag = format!("{name}_tag");
	layout.columns().iter().position(|column| column.name == tag && column.field_type.sumtype.is_some())
}

fn split_bound(bound: Result<OrderKeys, ValueError>) -> (Option<OrderKeys>, Option<ValueError>) {
	match bound {
		Ok(keys) => (Some(keys), None),
		Err(error) => (None, Some(error)),
	}
}

pub(crate) struct SortNode {
	input: Box<dyn QueryNode>,
	keys: Option<OrderKeys>,
	unbound: Option<ValueError>,
	sorted: Option<IntoIter<(EncodedKey, Row)>>,
}

impl SortNode {
	pub(crate) fn new(input: Box<dyn QueryNode>, by: Vec<SortKey>) -> Result<Self, ValueError> {
		let layout = input.layout();
		let bound = OrderKeys::bind(layout, &by);
		let (keys, unbound) = split_bound(bound);
		let node = Self {
			input,
			keys,
			unbound,
			sorted: None,
		};
		Ok(node)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::sort::collect")]
	fn collect_input<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Vec<(EncodedKey, Row)>, ValueError> {
		let mut rows = Vec::new();
		let mut charged = 0usize;
		let mut total = 0usize;
		while let Some(row) = self.input.next(rx, ctx)? {
			total += row.charge_size();
			charge_query_memory_bytes(&ctx.memory, &mut charged, total)?;
			rows.push(row);
		}
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let keys =
			self.keys.as_mut().ok_or_else(|| internal_error!("sort pulled again after its bind error"))?;
		keys.load_ranks(&ctx.services, rx)?;
		rows.into_iter().map(|row| Ok((keys.encode(&row)?, row))).collect()
	}
}

impl SortNode {
	fn fill_sorted<'a>(&mut self, rx: &mut Transaction<'a>, context: &mut QueryContext) -> Result<(), ValueError> {
		let keyed = self.collect_input(rx, context)?;
		let sorted = sort_rows(keyed);
		self.sorted.replace(sorted);
		Ok(())
	}

	fn take_row(&mut self) -> Option<Row> {
		self.sorted.as_mut().and_then(Iterator::next).map(|(_, row)| row)
	}
}

fn sort_rows(mut keyed: Vec<(EncodedKey, Row)>) -> IntoIter<(EncodedKey, Row)> {
	keyed.sort_by(|(left, _), (right, _)| left.cmp(right));
	keyed.into_iter()
}

impl QueryNode for SortNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::sort::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.sorted.is_none() {
			self.fill_sorted(rx, ctx)?;
		}
		let row = self.take_row();
		Ok(row)
	}

	fn describe(&self) -> (&'static str, String) {
		("SortNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}

#[cfg(test)]
mod tests;
