// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{RowLayout, names::NameLookup},
	view::{Row, RowSlot},
};
use reifydb_model::{interface::catalog::column::Column, internal_error};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};

#[cfg(test)]
use crate::vm::volcano::query::tests::pending::pausing;
use crate::vm::volcano::query::{Drain, QueryContext, QueryNode, WaitId};

pub(crate) struct DmlInput {
	node: Box<dyn QueryNode>,
	ctx: QueryContext,
	drain: Drain,
}

impl DmlInput {
	pub(crate) fn new(node: Box<dyn QueryNode>, ctx: QueryContext) -> Self {
		#[cfg(test)]
		let node = pausing(node);
		Self {
			node,
			ctx,
			drain: Drain::default(),
		}
	}

	pub(crate) fn fill(&mut self, txn: &mut Transaction<'_>) -> Result<Option<WaitId>, ValueError> {
		self.drain.fill(&mut self.node, txn, &mut self.ctx)
	}

	pub(crate) fn finish(mut self) -> (Box<dyn QueryNode>, Vec<Row>) {
		let rows = self.drain.take();
		(self.node, rows)
	}
}

pub(crate) fn unknown_column<'l>(
	layout: &'l RowLayout,
	columns: &[Column],
	is_extra: impl Fn(&str) -> bool,
) -> Option<&'l str> {
	let known = NameLookup::new(columns.iter().map(|column| column.name.as_str()));
	layout.user_columns().map(|column| column.name.as_str()).find(|name| !known.contains(name) && !is_extra(name))
}

pub(crate) struct RowAddress {
	row_number: Option<RowSlot>,
	partition: Option<RowSlot>,
}

impl RowAddress {
	pub(crate) fn of(layout: &RowLayout) -> Self {
		let slot = |system: SystemColumn| {
			layout.columns().iter().find(|column| column.name == system.name()).map(|column| column.slot)
		};
		Self {
			row_number: slot(SystemColumn::RowNumbers),
			partition: slot(SystemColumn::Partitions),
		}
	}

	pub(crate) fn has_row_number(&self) -> bool {
		self.row_number.is_some()
	}

	pub(crate) fn has_partition(&self) -> bool {
		self.partition.is_some()
	}

	pub(crate) fn row_number(&self, row: &Row) -> Result<RowNumber, ValueError> {
		let slot = self
			.row_number
			.ok_or_else(|| internal_error!("an input row has no {}", SystemColumn::RowNumbers))?;
		row.u64(slot)
			.map(RowNumber)
			.ok_or_else(|| internal_error!("an input row holds none in {}", SystemColumn::RowNumbers))
	}

	pub(crate) fn partition(&self, row: &Row) -> Result<Option<Partition>, ValueError> {
		match self.partition {
			None => Ok(None),
			Some(slot) => {
				row.blob(slot).map(|bytes| Some(Partition::from_encoded(bytes))).ok_or_else(|| {
					internal_error!("an input row holds none in {}", SystemColumn::Partitions)
				})
			}
		}
	}
}
