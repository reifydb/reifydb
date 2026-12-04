// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{
		id::object::{TableId, ViewId},
		namespace::Namespace,
		storage::StorageId,
		table::Table,
		view::View,
	},
	row::RowSettings,
};

use crate::{
	TransactionId,
	change::{Change, OperationType, TransactionalCatalogChanges},
};

impl TransactionalCatalogChanges {
	pub fn new(txn_id: TransactionId) -> Self {
		Self {
			txn_id,
			binding: Vec::new(),
			column_block: Vec::new(),
			config: Vec::new(),
			dictionary: Vec::new(),
			flow: Vec::new(),
			handler: Vec::new(),
			migration: Vec::new(),
			migration_event: Vec::new(),
			namespace: Vec::new(),
			procedure: Vec::new(),
			queue: Vec::new(),
			relationship: Vec::new(),
			ringbuffer: Vec::new(),
			series: Vec::new(),
			sink: Vec::new(),
			source: Vec::new(),
			sumtype: Vec::new(),
			test: Vec::new(),
			table: Vec::new(),
			identity: Vec::new(),
			authentication: Vec::new(),
			authentication_method: Vec::new(),
			role: Vec::new(),
			granted_role: Vec::new(),
			identity_attribute: Vec::new(),
			identity_attribute_value: Vec::new(),
			policy: Vec::new(),
			view: Vec::new(),
			windowed_view_group: Vec::new(),
			row_settings: Vec::new(),
			primary_key: Vec::new(),
			log: Vec::new(),
		}
	}

	pub fn get_table(&self, id: TableId) -> Option<&Table> {
		for change in self.table.iter().rev() {
			if let Some(table) = &change.post {
				if table.id == id {
					return Some(table);
				}
			} else if let Some(table) = &change.pre
				&& table.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	pub fn get_view(&self, id: ViewId) -> Option<&View> {
		for change in self.view.iter().rev() {
			if let Some(view) = &change.post {
				if view.id() == id {
					return Some(view);
				}
			} else if let Some(view) = &change.pre
				&& view.id() == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	pub fn get_row_settings(&self, storage: StorageId) -> Option<&RowSettings> {
		for change in self.row_settings.iter().rev() {
			if let Some((s, ttl)) = &change.post {
				if *s == storage {
					return Some(ttl);
				}
			} else if let Some((s, _)) = &change.pre
				&& *s == storage && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	pub fn txn_id(&self) -> TransactionId {
		self.txn_id
	}

	pub fn namespace(&self) -> &[Change<Namespace>] {
		&self.namespace
	}

	pub fn table(&self) -> &[Change<Table>] {
		&self.table
	}

	pub fn view(&self) -> &[Change<View>] {
		&self.view
	}

	pub fn clear(&mut self) {
		self.binding.clear();
		self.column_block.clear();
		self.config.clear();
		self.dictionary.clear();
		self.flow.clear();
		self.handler.clear();
		self.migration.clear();
		self.migration_event.clear();
		self.namespace.clear();
		self.procedure.clear();
		self.queue.clear();
		self.relationship.clear();
		self.ringbuffer.clear();
		self.series.clear();
		self.sink.clear();
		self.source.clear();
		self.sumtype.clear();
		self.test.clear();
		self.table.clear();
		self.identity.clear();
		self.authentication.clear();
		self.authentication_method.clear();
		self.role.clear();
		self.granted_role.clear();
		self.policy.clear();
		self.view.clear();
		self.windowed_view_group.clear();
		self.log.clear();
	}
}
