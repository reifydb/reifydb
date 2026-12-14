// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	flow::{
		dag::FlowDag,
		operator::{LookupObject, OperatorDef},
	},
	interface::catalog::id::object::{NamespaceId, TableId},
	key::{
		catalog::object::{TableKey, ViewKey},
		column::ColumnKey,
		queue::QueueKey,
		ringbuffer::RingBufferKey,
		series::SeriesKey,
	},
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::Catalog;

impl Catalog {
	pub(crate) fn rely_on_flow_sources(&self, txn: &mut AdminTransaction, dag: &FlowDag) -> Result<(), ValueError> {
		for (_, operator) in dag.graph.nodes() {
			match &operator.ty {
				OperatorDef::SourceTable {
					table,
					..
				}
				| OperatorDef::Lookup {
					right: LookupObject::Table(table),
					..
				} => self.rely_on_table(txn, *table)?,
				OperatorDef::SourceView {
					view,
				}
				| OperatorDef::Lookup {
					right: LookupObject::View(view),
					..
				} => txn.mark_read(&ViewKey::new(*view).into())?,
				OperatorDef::SourceRingBuffer {
					ringbuffer,
					..
				}
				| OperatorDef::Lookup {
					right: LookupObject::RingBuffer(ringbuffer),
					..
				} => txn.mark_read(&RingBufferKey::new(*ringbuffer).into())?,
				OperatorDef::SourceSeries {
					series,
					..
				} => txn.mark_read(&SeriesKey::new(*series).into())?,
				_ => {}
			}
		}
		Ok(())
	}

	fn rely_on_table(&self, txn: &mut AdminTransaction, id: TableId) -> Result<(), ValueError> {
		txn.mark_read(&TableKey::new(id).into())?;
		let Some(table) = self.find_table(&mut Transaction::Admin(&mut *txn), id)? else {
			return Ok(());
		};
		for column in &table.columns {
			txn.mark_read(&ColumnKey::new(id, column.id).into())?;
		}
		Ok(())
	}

	pub(crate) fn rely_on_object_named(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		name: &str,
	) -> Result<(), ValueError> {
		if let Some(table) = self.find_table_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&TableKey::new(table.id).into())?;
		}
		if let Some(view) = self.find_view_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&ViewKey::new(view.id()).into())?;
		}
		if let Some(ringbuffer) =
			self.find_ringbuffer_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)?
		{
			txn.mark_read(&RingBufferKey::new(ringbuffer.id).into())?;
		}
		if let Some(series) = self.find_series_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&SeriesKey::new(series.id).into())?;
		}
		if let Some(queue) = self.find_queue_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&QueueKey::new(queue.id).into())?;
		}
		Ok(())
	}
}
