// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_core::{internal_error, value::column::builder::ColumnBuilder};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn, value_type::ValueType},
};

use crate::vm::volcano::{
	layout::RowLayout,
	query::{QueryContext, QueryNode},
};

pub(crate) fn drain_rows(
	node: &mut Box<dyn QueryNode>,
	txn: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<Vec<Row>, ValueError> {
	let mut ctx = context.clone();
	let mut rows = Vec::new();
	while let Some(row) = node.next(txn, &mut ctx)? {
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
			Some(slot) => row.u128(slot).map(|value| Some(Partition(value))).ok_or_else(|| {
				internal_error!("an input row holds none in {}", SystemColumn::Partitions)
			}),
		}
	}
}

pub(crate) fn row_columns(layout: &RowLayout, rows: &[&Row], skip: impl Fn(&str) -> bool) -> Vec<(FieldRef, ArrayRef)> {
	let mut columns = Vec::new();
	for column in layout.user_columns().filter(|column| !skip(&column.name)) {
		let value_type = column.field_type.value_type.clone().unwrap_or(ValueType::Any);
		let mut builder = ColumnBuilder::with_capacity(value_type, rows.len());
		for row in rows {
			builder.push_value(row.value(column.slot));
		}
		columns.push(builder.finish(&column.name));
	}
	columns
}
