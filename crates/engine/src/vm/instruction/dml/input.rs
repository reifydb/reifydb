// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::internal_error;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};

use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

pub(crate) fn drain_rows(
	node: &mut Box<dyn QueryNode>,
	txn: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<Vec<Row>, ValueError> {
	let mut ctx = context.clone();
	let mut rows = Vec::new();
	while let Some(row) = match node.next(txn, &mut ctx)? {
		Next::Row(row) => Some(row),
		Next::Done => None,
		Next::Pending(wait) => panic!("volcano returned pending {wait:?} without an async shell"),
	} {
		rows.push(row);
	}
	Ok(rows)
}

pub(crate) fn unknown_column<'l>(layout: &'l RowLayout, known: impl Fn(&str) -> bool) -> Option<&'l str> {
	layout.user_columns().map(|column| column.name.as_str()).find(|name| !known(name))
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
