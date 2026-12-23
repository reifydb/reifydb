// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackTableChangeOperations,
	id::object::{NamespaceId, TableId},
	table::Table,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalTableChanges, history::History},
	interceptor::table::{
		TablePostCreateContext, TablePostUpdateContext, TablePreDeleteContext, TablePreUpdateContext,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackTableChangeOperations for AdminTransaction {
	fn track_table_created(&mut self, table: Table) -> Result<(), ValueError> {
		self.interceptors.table_post_create.execute(TablePostCreateContext::new(&table))?;
		let change = Change {
			pre: None,
			post: Some(table),
			op: OperationType::Create,
		};
		self.changes.add_table_change(change);
		Ok(())
	}

	fn track_table_updated(&mut self, pre: Table, post: Table) -> Result<(), ValueError> {
		self.interceptors.table_pre_update.execute(TablePreUpdateContext::new(&pre))?;
		self.interceptors.table_post_update.execute(TablePostUpdateContext::new(&pre, &post))?;
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_table_change(change);
		Ok(())
	}

	fn track_table_deleted(&mut self, table: Table) -> Result<(), ValueError> {
		self.interceptors.table_pre_delete.execute(TablePreDeleteContext::new(&table))?;
		let change = Change {
			pre: Some(table),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_table_change(change);
		Ok(())
	}
}

impl TransactionalTableChanges for AdminTransaction {
	fn find_table(&self, id: TableId) -> Option<&Table> {
		self.changes.table.find_latest(|table| table.id, id)
	}

	fn find_table_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Table> {
		self.changes.table.find_latest(|table| (table.namespace, table.name.as_str()), (namespace, name))
	}

	fn is_table_deleted(&self, id: TableId) -> bool {
		self.changes.table.is_gone(|table| table.id, id)
	}

	fn is_table_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.table.is_gone(|table| (table.namespace, table.name.as_str()), (namespace, name))
	}
}
