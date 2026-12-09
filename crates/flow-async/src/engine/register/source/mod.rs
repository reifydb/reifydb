// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowFamily;
use reifydb_core::{
	flow::dag::FlowDag,
	interface::catalog::{
		flow::OperatorId,
		id::{
			buffer::{RingBufferId, SeriesId},
			object::{TableId, ViewId},
		},
		object::ObjectId,
	},
};
use reifydb_flow::operator::source::{SourceOperator, sumtype_tags};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::engine::FlowEngineInner;

impl FlowEngineInner {
	#[inline]
	pub(crate) fn add_source_table(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		table: TableId,
	) -> Result<(), ValueError> {
		let table = self.catalog.get_table(&mut txn.reborrow(), table)?;
		let tags = sumtype_tags(&table.columns);

		self.add_source(flow.id, operator_id, ObjectId::table(table.id));
		self.operators.insert(
			(flow.id, operator_id),
			Box::new(SourceOperator::from_columns(operator_id, &table.columns, tags, RowFamily::Table)?),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_source_ringbuffer(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		ringbuffer: RingBufferId,
	) -> Result<(), ValueError> {
		let rb = self.catalog.get_ringbuffer(&mut txn.reborrow(), ringbuffer)?;
		let tags = sumtype_tags(&rb.columns);
		self.add_source(flow.id, operator_id, ObjectId::ringbuffer(rb.id));
		self.operators.insert(
			(flow.id, operator_id),
			Box::new(SourceOperator::from_columns(operator_id, &rb.columns, tags, RowFamily::RingBuffer)?),
		);
		Ok(())
	}

	#[inline]
	pub(crate) fn add_source_series(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		series: SeriesId,
	) -> Result<(), ValueError> {
		let s = self.catalog.get_series(&mut txn.reborrow(), series)?;
		self.add_source(flow.id, operator_id, ObjectId::series(s.id));
		self.operators.insert((flow.id, operator_id), Box::new(SourceOperator::from_series(operator_id, &s)?));
		Ok(())
	}

	#[inline]
	pub(crate) fn add_source_view(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		view: ViewId,
	) -> Result<(), ValueError> {
		let view = self.catalog.get_view(&mut txn.reborrow(), view)?;
		let tags = sumtype_tags(view.columns());
		self.add_source(flow.id, operator_id, ObjectId::view(view.id()));
		self.operators.insert(
			(flow.id, operator_id),
			Box::new(SourceOperator::from_columns(
				operator_id,
				view.columns(),
				tags,
				view.storage_kind().row_family(),
			)?),
		);
		Ok(())
	}
}

#[cfg(test)]
mod tests;
