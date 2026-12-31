// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	flow::{
		dag::FlowDag,
		operator::{LookupObject, OperatorDef},
	},
	interface::catalog::id::object::{NamespaceId, TableId},
	key::{
		catalog::object::{TableKey, ViewKey},
		column::ColumnKey,
		namespace::NamespaceKey,
		queue::QueueKey,
		ringbuffer::RingBufferKey,
		series::SeriesKey,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::CatalogImpl;

impl CatalogImpl {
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

	pub(crate) fn rely_on_namespace_named(&self, txn: &mut AdminTransaction, path: &str) -> Result<(), ValueError> {
		if let Some(namespace) = self.find_namespace_by_path(&mut Transaction::Admin(&mut *txn), path)? {
			txn.mark_read(&NamespaceKey::new(namespace.id()).into())?;
		}
		Ok(())
	}

	pub(crate) fn rely_on_object_named(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut found = false;
		if let Some(table) = self.find_table_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&TableKey::new(table.id).into())?;
			found = true;
		}
		if let Some(view) = self.find_view_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&ViewKey::new(view.id()).into())?;
			found = true;
		}
		if let Some(ringbuffer) =
			self.find_ringbuffer_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)?
		{
			txn.mark_read(&RingBufferKey::new(ringbuffer.id).into())?;
			found = true;
		}
		if let Some(series) = self.find_series_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&SeriesKey::new(series.id).into())?;
			found = true;
		}
		if let Some(queue) = self.find_queue_by_name(&mut Transaction::Admin(&mut *txn), namespace, name)? {
			txn.mark_read(&QueueKey::new(queue.id).into())?;
			found = true;
		}
		if !found {
			let namespace = self.get_namespace(&mut Transaction::Admin(&mut *txn), namespace)?;
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Table,
				namespace: namespace.name().to_string(),
				name: name.to_string(),
				fragment: Fragment::internal(name),
			}
			.into());
		}
		Ok(())
	}
}
