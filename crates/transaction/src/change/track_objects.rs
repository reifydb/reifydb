// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		binding::Binding,
		column_block::ColumnBlock,
		config::Config,
		dictionary::Dictionary,
		durable_subscription::DurableSubscription,
		flow::FlowEntry,
		handler::Handler,
		key::PrimaryKey,
		migration::{Migration, MigrationEvent},
		namespace::Namespace,
		object::ObjectId,
		procedure::Procedure,
		queue::Queue,
		relationship::Relationship,
		ringbuffer::RingBuffer,
		series::Series,
		sink::Sink,
		source::Source,
		storage::StorageId,
		sumtype::SumType,
		table::Table,
		test::Test,
		view::View,
		windowed_view_group::WindowedViewGroup,
	},
	row::RowSettings,
};

use crate::change::{TransactionalCatalogChanges, entry::Change, operation::Operation};

impl TransactionalCatalogChanges {
	pub fn add_binding_change(&mut self, change: Change<Binding>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|b| b.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.binding.push(change);
		self.log.push(Operation::Binding {
			id,
			op,
		});
	}

	pub fn add_config_change(&mut self, change: Change<Config>) {
		let key = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|c| c.key)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.config.push(change);
		self.log.push(Operation::Config {
			key,
			op,
		});
	}

	pub fn add_dictionary_change(&mut self, change: Change<Dictionary>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|d| d.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.dictionary.push(change);
		self.log.push(Operation::Dictionary {
			id,
			op,
		});
	}

	pub fn add_column_block_change(&mut self, change: Change<ColumnBlock>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.column_block.push(change);
		self.log.push(Operation::ColumnBlock {
			id,
			op,
		});
	}

	pub fn add_flow_change(&mut self, change: Change<FlowEntry>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|e| e.flow.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.flow.push(change);
		self.log.push(Operation::Flow {
			id,
			op,
		});
	}

	pub fn add_namespace_change(&mut self, change: Change<Namespace>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id())
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.namespace.push(change);
		self.log.push(Operation::Namespace {
			id,
			op,
		});
	}

	pub fn add_handler_change(&mut self, change: Change<Handler>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|h| h.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.handler.push(change);
		self.log.push(Operation::Handler {
			id,
			op,
		});
	}

	pub fn add_migration_change(&mut self, change: Change<Migration>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|m| m.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.migration.push(change);
		self.log.push(Operation::Migration {
			id,
			op,
		});
	}

	pub fn add_migration_event_change(&mut self, change: Change<MigrationEvent>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|e| e.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.migration_event.push(change);
		self.log.push(Operation::MigrationEvent {
			id,
			op,
		});
	}

	pub fn add_procedure_change(&mut self, change: Change<Procedure>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|p| p.id())
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.procedure.push(change);
		self.log.push(Operation::Procedure {
			id,
			op,
		});
	}

	pub fn add_relationship_change(&mut self, change: Change<Relationship>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|r| r.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.relationship.push(change);
		self.log.push(Operation::Relationship {
			id,
			op,
		});
	}

	pub fn add_test_change(&mut self, change: Change<Test>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|t| t.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.test.push(change);
		self.log.push(Operation::Test {
			id,
			op,
		});
	}

	pub fn add_queue_change(&mut self, change: Change<Queue>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|q| q.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.queue.push(change);
		self.log.push(Operation::Queue {
			id,
			op,
		});
	}

	pub fn add_ringbuffer_change(&mut self, change: Change<RingBuffer>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|rb| rb.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.ringbuffer.push(change);
		self.log.push(Operation::RingBuffer {
			id,
			op,
		});
	}

	pub fn add_series_change(&mut self, change: Change<Series>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.series.push(change);
		self.log.push(Operation::Series {
			id,
			op,
		});
	}

	pub fn add_sink_change(&mut self, change: Change<Sink>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.sink.push(change);
		self.log.push(Operation::Sink {
			id,
			op,
		});
	}

	pub fn add_windowed_view_group_change(&mut self, change: Change<WindowedViewGroup>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|g| g.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.windowed_view_group.push(change);
		self.log.push(Operation::WindowedViewGroup {
			id,
			op,
		});
	}

	pub fn add_durable_subscription_change(&mut self, change: Change<DurableSubscription>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.durable_subscription.push(change);
		self.log.push(Operation::DurableSubscription {
			id,
			op,
		});
	}

	pub fn add_source_change(&mut self, change: Change<Source>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.source.push(change);
		self.log.push(Operation::Source {
			id,
			op,
		});
	}

	pub fn add_table_change(&mut self, change: Change<Table>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|t| t.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.table.push(change);
		self.log.push(Operation::Table {
			id,
			op,
		});
	}

	pub fn add_view_change(&mut self, change: Change<View>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|v| v.id())
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.view.push(change);
		self.log.push(Operation::View {
			id,
			op,
		});
	}

	pub fn add_sumtype_change(&mut self, change: Change<SumType>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|s| s.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.sumtype.push(change);
		self.log.push(Operation::SumType {
			id,
			op,
		});
	}

	pub fn add_row_settings_change(&mut self, change: Change<(StorageId, RowSettings)>) {
		let object = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|(s, _)| *s)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.row_settings.push(change);
		self.log.push(Operation::Ttl {
			object: object.into(),
			op,
		});
	}

	pub fn add_primary_key_change(&mut self, change: Change<(ObjectId, PrimaryKey)>) {
		let object = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|(s, _)| *s)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.primary_key.push(change);
		self.log.push(Operation::PrimaryKey {
			object,
			op,
		});
	}
}
