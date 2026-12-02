// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{
		binding::Binding,
		column_block::ColumnBlock,
		dictionary::Dictionary,
		flow::{FlowEntry, FlowId},
		handler::Handler,
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			column::ColumnBlockId,
			connector::{BindingId, SinkId, SourceId},
			object::{NamespaceId, RelationshipId, TableId, ViewId, WindowedViewGroupId},
			routine::{HandlerId, ProcedureId, TestId},
		},
		migration::Migration,
		namespace::Namespace,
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
use reifydb_value::value::{dictionary::DictionaryId, sumtype::SumTypeId};

use crate::{
	change::{
		TransactionalBindingChanges, TransactionalChanges, TransactionalColumnBlockChanges,
		TransactionalDictionaryChanges, TransactionalFlowChanges, TransactionalHandlerChanges,
		TransactionalMigrationChanges, TransactionalNamespaceChanges, TransactionalProcedureChanges,
		TransactionalQueueChanges, TransactionalRelationshipChanges, TransactionalRingBufferChanges,
		TransactionalRowSettingsChanges, TransactionalSeriesChanges, TransactionalSinkChanges,
		TransactionalSourceChanges, TransactionalSumTypeChanges, TransactionalTableChanges,
		TransactionalTestChanges, TransactionalViewChanges, TransactionalWindowedViewGroupChanges,
	},
	transaction::query::QueryTransaction,
};

impl TransactionalDictionaryChanges for QueryTransaction {
	fn find_dictionary(&self, _id: DictionaryId) -> Option<&Dictionary> {
		None
	}

	fn find_dictionary_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Dictionary> {
		None
	}

	fn is_dictionary_deleted(&self, _id: DictionaryId) -> bool {
		false
	}

	fn is_dictionary_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalColumnBlockChanges for QueryTransaction {
	fn find_column_block(&self, _id: ColumnBlockId) -> Option<&ColumnBlock> {
		None
	}

	fn is_column_block_deleted(&self, _id: ColumnBlockId) -> bool {
		false
	}
}

impl TransactionalFlowChanges for QueryTransaction {
	fn find_flow(&self, _id: FlowId) -> Option<&FlowEntry> {
		None
	}

	fn find_flow_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&FlowEntry> {
		None
	}

	fn is_flow_deleted(&self, _id: FlowId) -> bool {
		false
	}

	fn is_flow_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalNamespaceChanges for QueryTransaction {
	fn find_namespace(&self, _id: NamespaceId) -> Option<&Namespace> {
		None
	}

	fn find_namespace_by_name(&self, _name: &str) -> Option<&Namespace> {
		None
	}

	fn is_namespace_deleted(&self, _id: NamespaceId) -> bool {
		false
	}

	fn is_namespace_deleted_by_name(&self, _name: &str) -> bool {
		false
	}
}

impl TransactionalProcedureChanges for QueryTransaction {
	fn find_procedure(&self, _id: ProcedureId) -> Option<&Procedure> {
		None
	}

	fn find_procedure_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Procedure> {
		None
	}

	fn is_procedure_deleted(&self, _id: ProcedureId) -> bool {
		false
	}

	fn is_procedure_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalTestChanges for QueryTransaction {
	fn find_test(&self, _id: TestId) -> Option<&Test> {
		None
	}

	fn find_test_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Test> {
		None
	}

	fn is_test_deleted(&self, _id: TestId) -> bool {
		false
	}

	fn is_test_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalQueueChanges for QueryTransaction {
	fn find_queue(&self, _id: QueueId) -> Option<&Queue> {
		None
	}

	fn find_queue_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Queue> {
		None
	}

	fn is_queue_deleted(&self, _id: QueueId) -> bool {
		false
	}

	fn is_queue_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalRingBufferChanges for QueryTransaction {
	fn find_ringbuffer(&self, _id: RingBufferId) -> Option<&RingBuffer> {
		None
	}

	fn find_ringbuffer_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&RingBuffer> {
		None
	}

	fn is_ringbuffer_deleted(&self, _id: RingBufferId) -> bool {
		false
	}

	fn is_ringbuffer_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalSeriesChanges for QueryTransaction {
	fn find_series(&self, _id: SeriesId) -> Option<&Series> {
		None
	}

	fn find_series_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Series> {
		None
	}

	fn is_series_deleted(&self, _id: SeriesId) -> bool {
		false
	}

	fn is_series_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalTableChanges for QueryTransaction {
	fn find_table(&self, _id: TableId) -> Option<&Table> {
		None
	}

	fn find_table_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Table> {
		None
	}

	fn is_table_deleted(&self, _id: TableId) -> bool {
		false
	}

	fn is_table_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalRelationshipChanges for QueryTransaction {
	fn find_relationship(&self, _id: RelationshipId) -> Option<&Relationship> {
		None
	}

	fn find_relationship_by_name(
		&self,
		_namespace: NamespaceId,
		_source_table: TableId,
		_name: &str,
	) -> Option<&Relationship> {
		None
	}

	fn is_relationship_deleted(&self, _id: RelationshipId) -> bool {
		false
	}

	fn is_relationship_deleted_by_name(
		&self,
		_namespace: NamespaceId,
		_source_table: TableId,
		_name: &str,
	) -> bool {
		false
	}
}

impl TransactionalViewChanges for QueryTransaction {
	fn find_view(&self, _id: ViewId) -> Option<&View> {
		None
	}

	fn find_view_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&View> {
		None
	}

	fn is_view_deleted(&self, _id: ViewId) -> bool {
		false
	}

	fn is_view_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalSumTypeChanges for QueryTransaction {
	fn find_sumtype(&self, _id: SumTypeId) -> Option<&SumType> {
		None
	}

	fn find_sumtype_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&SumType> {
		None
	}

	fn is_sumtype_deleted(&self, _id: SumTypeId) -> bool {
		false
	}

	fn is_sumtype_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalHandlerChanges for QueryTransaction {
	fn find_handler_by_id(&self, _id: HandlerId) -> Option<&Handler> {
		None
	}

	fn find_handler_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Handler> {
		None
	}

	fn is_handler_deleted(&self, _id: HandlerId) -> bool {
		false
	}

	fn is_handler_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalMigrationChanges for QueryTransaction {
	fn find_migration_by_name(&self, _name: &str) -> Option<&Migration> {
		None
	}
}

impl TransactionalSourceChanges for QueryTransaction {
	fn find_source(&self, _id: SourceId) -> Option<&Source> {
		None
	}

	fn find_source_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Source> {
		None
	}

	fn is_source_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalSinkChanges for QueryTransaction {
	fn find_sink(&self, _id: SinkId) -> Option<&Sink> {
		None
	}

	fn find_sink_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Sink> {
		None
	}

	fn is_sink_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalWindowedViewGroupChanges for QueryTransaction {
	fn find_windowed_view_group(&self, _id: WindowedViewGroupId) -> Option<&WindowedViewGroup> {
		None
	}

	fn find_windowed_view_group_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&WindowedViewGroup> {
		None
	}

	fn is_windowed_view_group_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalRowSettingsChanges for QueryTransaction {
	fn find_row_settings(&self, _storage: StorageId) -> Option<&RowSettings> {
		None
	}
}

impl TransactionalBindingChanges for QueryTransaction {
	fn find_binding(&self, _id: BindingId) -> Option<&Binding> {
		None
	}

	fn find_binding_by_name(&self, _namespace: NamespaceId, _name: &str) -> Option<&Binding> {
		None
	}

	fn is_binding_deleted(&self, _id: BindingId) -> bool {
		false
	}

	fn is_binding_deleted_by_name(&self, _namespace: NamespaceId, _name: &str) -> bool {
		false
	}
}

impl TransactionalChanges for QueryTransaction {}
