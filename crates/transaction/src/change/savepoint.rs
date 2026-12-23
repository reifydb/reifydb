// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::change::TransactionalCatalogChanges;

pub struct CatalogChangesSavepoint {
	binding_len: usize,
	column_block_len: usize,
	config_len: usize,
	dictionary_len: usize,
	flow_len: usize,
	handler_len: usize,
	migration_len: usize,
	migration_event_len: usize,
	namespace_len: usize,
	procedure_len: usize,
	queue_len: usize,
	relationship_len: usize,
	ringbuffer_len: usize,
	series_len: usize,
	sink_len: usize,
	source_len: usize,
	sumtype_len: usize,
	test_len: usize,
	table_len: usize,
	identity_len: usize,
	authentication_len: usize,
	authentication_method_len: usize,
	role_len: usize,
	granted_role_len: usize,
	identity_attribute_len: usize,
	identity_attribute_value_len: usize,
	policy_len: usize,
	policy_operations_len: usize,
	view_len: usize,
	windowed_view_group_len: usize,
	durable_subscription_len: usize,
	row_settings_len: usize,
	row_shape_len: usize,
	primary_key_len: usize,
	log_len: usize,
}

impl TransactionalCatalogChanges {
	pub fn savepoint(&self) -> CatalogChangesSavepoint {
		CatalogChangesSavepoint {
			binding_len: self.binding.len(),
			column_block_len: self.column_block.len(),
			config_len: self.config.len(),
			dictionary_len: self.dictionary.len(),
			flow_len: self.flow.len(),
			handler_len: self.handler.len(),
			migration_len: self.migration.len(),
			migration_event_len: self.migration_event.len(),
			namespace_len: self.namespace.len(),
			procedure_len: self.procedure.len(),
			queue_len: self.queue.len(),
			relationship_len: self.relationship.len(),
			ringbuffer_len: self.ringbuffer.len(),
			series_len: self.series.len(),
			sink_len: self.sink.len(),
			source_len: self.source.len(),
			sumtype_len: self.sumtype.len(),
			test_len: self.test.len(),
			table_len: self.table.len(),
			identity_len: self.identity.len(),
			authentication_len: self.authentication.len(),
			authentication_method_len: self.authentication_method.len(),
			role_len: self.role.len(),
			granted_role_len: self.granted_role.len(),
			identity_attribute_len: self.identity_attribute.len(),
			identity_attribute_value_len: self.identity_attribute_value.len(),
			policy_len: self.policy.len(),
			policy_operations_len: self.policy_operations.len(),
			view_len: self.view.len(),
			windowed_view_group_len: self.windowed_view_group.len(),
			durable_subscription_len: self.durable_subscription.len(),
			row_settings_len: self.row_settings.len(),
			row_shape_len: self.row_shape.len(),
			primary_key_len: self.primary_key.len(),
			log_len: self.log.len(),
		}
	}

	pub fn restore_savepoint(&mut self, sp: CatalogChangesSavepoint) {
		self.binding.truncate(sp.binding_len);
		self.column_block.truncate(sp.column_block_len);
		self.config.truncate(sp.config_len);
		self.dictionary.truncate(sp.dictionary_len);
		self.flow.truncate(sp.flow_len);
		self.handler.truncate(sp.handler_len);
		self.migration.truncate(sp.migration_len);
		self.migration_event.truncate(sp.migration_event_len);
		self.namespace.truncate(sp.namespace_len);
		self.procedure.truncate(sp.procedure_len);
		self.queue.truncate(sp.queue_len);
		self.relationship.truncate(sp.relationship_len);
		self.ringbuffer.truncate(sp.ringbuffer_len);
		self.series.truncate(sp.series_len);
		self.sink.truncate(sp.sink_len);
		self.source.truncate(sp.source_len);
		self.sumtype.truncate(sp.sumtype_len);
		self.test.truncate(sp.test_len);
		self.table.truncate(sp.table_len);
		self.identity.truncate(sp.identity_len);
		self.authentication.truncate(sp.authentication_len);
		self.authentication_method.truncate(sp.authentication_method_len);
		self.role.truncate(sp.role_len);
		self.granted_role.truncate(sp.granted_role_len);
		self.identity_attribute.truncate(sp.identity_attribute_len);
		self.identity_attribute_value.truncate(sp.identity_attribute_value_len);
		self.policy.truncate(sp.policy_len);
		self.policy_operations.truncate(sp.policy_operations_len);
		self.view.truncate(sp.view_len);
		self.windowed_view_group.truncate(sp.windowed_view_group_len);
		self.durable_subscription.truncate(sp.durable_subscription_len);
		self.row_settings.truncate(sp.row_settings_len);
		self.row_shape.truncate(sp.row_shape_len);
		self.primary_key.truncate(sp.primary_key_len);
		self.log.truncate(sp.log_len);
	}
}
