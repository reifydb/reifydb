// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::vec::IntoIter;

use reifydb_codec::{
	key::{encoded::EncodedKey, serializer::KeySerializer, value::extend_value_with_direction},
	row::{
		layout::RowLayout,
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
	value::{
		Value,
		sumtype::SumTypeId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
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
		let keys = by
			.iter()
			.map(|key| {
				let index = resolve_layout_column(layout, key.column.text())
					.ok_or_else(|| error!(query::column_not_found(key.column.clone())))?;
				let column = &layout.columns()[index];
				let ty = column_type(&column.field_type);
				if !column.name.starts_with('#') && !ty.is_scalar() {
					return Err(error!(operation::sort_key_not_orderable(key.column.clone(), ty)));
				}
				Ok(OrderKey {
					slot: column.slot,
					key_type: ty.inner_type().clone(),
					direction: key.direction.clone(),
					sumtype: column.field_type.sumtype,
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			keys,
			ranks: None,
		})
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

pub(crate) fn column_type(field_type: &FieldType) -> ValueType {
	field_type.value_type.clone().unwrap_or_else(|| ValueType::Option(Box::new(ValueType::Any)))
}

pub(crate) fn resolve_layout_column(layout: &RowLayout, name: &str) -> Option<usize> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	SystemColumn::ALL
		.into_iter()
		.find(|column| &column.name()[1..] == bare)
		.and_then(|column| layout.position(column.name()))
		.or_else(|| layout.position(name))
		.or_else(|| sumtype_tag_position(layout, name))
}

pub(crate) fn sumtype_tag_position(layout: &RowLayout, name: &str) -> Option<usize> {
	let tag = format!("{name}_tag");
	layout.columns().iter().position(|column| column.name == tag && column.field_type.sumtype.is_some())
}

pub(crate) struct SortNode {
	input: Box<dyn QueryNode>,
	keys: Option<OrderKeys>,
	unbound: Option<ValueError>,
	sorted: Option<IntoIter<(EncodedKey, Row)>>,
}

impl SortNode {
	pub(crate) fn new(input: Box<dyn QueryNode>, by: Vec<SortKey>) -> Result<Self, ValueError> {
		let (keys, unbound) = match OrderKeys::bind(input.layout(), &by) {
			Ok(keys) => (Some(keys), None),
			Err(error) => (None, Some(error)),
		};
		Ok(Self {
			input,
			keys,
			unbound,
			sorted: None,
		})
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

impl QueryNode for SortNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::sort::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.sorted.is_none() {
			let mut keyed = self.collect_input(rx, ctx)?;
			keyed.sort_by(|(left, _), (right, _)| left.cmp(right));
			self.sorted = Some(keyed.into_iter());
		}
		Ok(self.sorted.as_mut().and_then(Iterator::next).map(|(_, row)| row))
	}
}

#[cfg(test)]
mod tests;
