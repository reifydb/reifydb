// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{namespace::Namespace, table::Table, view::View};

use crate::{
	TransactionId,
	change::{TransactionalCatalogChanges, entry::Change},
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
			policy_operations: Vec::new(),
			view: Vec::new(),
			windowed_view_group: Vec::new(),
			durable_subscription: Vec::new(),
			row_settings: Vec::new(),
			row_shape: Vec::new(),
			primary_key: Vec::new(),
			log: Vec::new(),
		}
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
		self.policy_operations.clear();
		self.view.clear();
		self.windowed_view_group.clear();
		self.durable_subscription.clear();
		self.log.clear();
	}
}
