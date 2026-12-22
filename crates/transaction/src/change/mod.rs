// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowShape, registered::RegisteredRowShape},
};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		authentication::{Authentication, AuthenticationId},
		authentication_method::AuthenticationMethod,
		binding::Binding,
		column_block::ColumnBlock,
		config::Config,
		dictionary::Dictionary,
		durable_subscription::DurableSubscription,
		flow::{FlowEntry, FlowId},
		handler::Handler,
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			column::ColumnBlockId,
			connector::BindingId,
			object::{NamespaceId, TableId, ViewId},
			routine::{HandlerId, ProcedureId, TestId},
		},
		identity::{
			GrantedRole, Identity, IdentityAttribute, IdentityAttributeId, IdentityAttributeValue, Role,
			RoleId,
		},
		key::PrimaryKey,
		migration::{Migration, MigrationEvent},
		namespace::Namespace,
		object::ObjectId,
		policy::{Policy, PolicyId, PolicyOperation},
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
use reifydb_value::value::{
	datetime::DateTime, dictionary::DictionaryId, identity::IdentityId, partition::Partition,
	row_number::RowNumber, sumtype::SumTypeId,
};

use crate::{
	TransactionId,
	change::{entry::Change, operation::Operation},
};

pub mod entry;
pub(crate) mod history;
pub mod operation;
pub mod savepoint;
pub(crate) mod state;
pub(crate) mod track_access;
pub(crate) mod track_objects;

pub trait TransactionalChanges:
	TransactionalBindingChanges
	+ TransactionalColumnBlockChanges
	+ TransactionalDictionaryChanges
	+ TransactionalFlowChanges
	+ TransactionalHandlerChanges
	+ TransactionalMigrationChanges
	+ TransactionalNamespaceChanges
	+ TransactionalProcedureChanges
	+ TransactionalQueueChanges
	+ TransactionalRelationshipChanges
	+ TransactionalRingBufferChanges
	+ TransactionalRoleChanges
	+ TransactionalPolicyChanges
	+ TransactionalSeriesChanges
	+ TransactionalSinkChanges
	+ TransactionalWindowedViewGroupChanges
	+ TransactionalDurableSubscriptionChanges
	+ TransactionalSourceChanges
	+ TransactionalSumTypeChanges
	+ TransactionalTableChanges
	+ TransactionalTestChanges
	+ TransactionalAuthenticationChanges
	+ TransactionalAuthenticationMethodChanges
	+ TransactionalIdentityChanges
	+ TransactionalGrantedRoleChanges
	+ TransactionalIdentityAttributeChanges
	+ TransactionalIdentityAttributeValueChanges
	+ TransactionalViewChanges
{
}

pub trait TransactionalBindingChanges {
	fn find_binding(&self, id: BindingId) -> Option<&Binding>;

	fn find_binding_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Binding>;

	fn is_binding_deleted(&self, id: BindingId) -> bool;

	fn is_binding_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalDictionaryChanges {
	fn find_dictionary(&self, id: DictionaryId) -> Option<&Dictionary>;

	fn find_dictionary_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Dictionary>;

	fn is_dictionary_deleted(&self, id: DictionaryId) -> bool;

	fn is_dictionary_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalColumnBlockChanges {
	fn find_column_block(&self, id: ColumnBlockId) -> Option<&ColumnBlock>;

	fn is_column_block_deleted(&self, id: ColumnBlockId) -> bool;
}

pub trait TransactionalNamespaceChanges {
	fn find_namespace(&self, id: NamespaceId) -> Option<&Namespace>;

	fn find_namespace_by_name(&self, name: &str) -> Option<&Namespace>;

	fn is_namespace_deleted(&self, id: NamespaceId) -> bool;

	fn is_namespace_deleted_by_name(&self, name: &str) -> bool;
}

pub trait TransactionalFlowChanges {
	fn find_flow(&self, id: FlowId) -> Option<&FlowEntry>;

	fn find_flow_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&FlowEntry>;

	fn is_flow_deleted(&self, id: FlowId) -> bool;

	fn is_flow_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalTableChanges {
	fn find_table(&self, id: TableId) -> Option<&Table>;

	fn find_table_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Table>;

	fn is_table_deleted(&self, id: TableId) -> bool;

	fn is_table_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalProcedureChanges {
	fn find_procedure_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Procedure>;

	fn is_procedure_deleted(&self, id: ProcedureId) -> bool;

	fn is_procedure_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalTestChanges {
	fn find_test(&self, id: TestId) -> Option<&Test>;

	fn find_test_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Test>;

	fn is_test_deleted(&self, id: TestId) -> bool;

	fn is_test_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalQueueChanges {
	fn find_queue(&self, id: QueueId) -> Option<&Queue>;

	fn find_queue_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Queue>;

	fn is_queue_deleted(&self, id: QueueId) -> bool;

	fn is_queue_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalRelationshipChanges {
	fn find_relationship_by_name(
		&self,
		namespace: NamespaceId,
		source_table: TableId,
		name: &str,
	) -> Option<&Relationship>;

	fn is_relationship_deleted_by_name(&self, namespace: NamespaceId, source_table: TableId, name: &str) -> bool;
}

pub trait TransactionalRingBufferChanges {
	fn find_ringbuffer(&self, id: RingBufferId) -> Option<&RingBuffer>;

	fn find_ringbuffer_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&RingBuffer>;

	fn is_ringbuffer_deleted(&self, id: RingBufferId) -> bool;

	fn is_ringbuffer_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalSeriesChanges {
	fn find_series(&self, id: SeriesId) -> Option<&Series>;

	fn find_series_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Series>;

	fn is_series_deleted(&self, id: SeriesId) -> bool;

	fn is_series_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalViewChanges {
	fn find_view(&self, id: ViewId) -> Option<&View>;

	fn find_view_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&View>;

	fn is_view_deleted(&self, id: ViewId) -> bool;

	fn is_view_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalSumTypeChanges {
	fn find_sumtype(&self, id: SumTypeId) -> Option<&SumType>;

	fn find_sumtype_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&SumType>;

	fn is_sumtype_deleted(&self, id: SumTypeId) -> bool;

	fn is_sumtype_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalHandlerChanges {
	fn find_handler_by_id(&self, id: HandlerId) -> Option<&Handler>;

	fn find_handler_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Handler>;

	fn is_handler_deleted(&self, id: HandlerId) -> bool;

	fn is_handler_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalIdentityChanges {
	fn find_identity(&self, id: IdentityId) -> Option<&Identity>;

	fn find_identity_by_name(&self, name: &str) -> Option<&Identity>;

	fn is_identity_deleted(&self, id: IdentityId) -> bool;

	fn is_identity_name_vacated(&self, name: &str) -> bool;
}

pub trait TransactionalRoleChanges {
	fn find_role(&self, id: RoleId) -> Option<&Role>;

	fn find_role_by_name(&self, name: &str) -> Option<&Role>;

	fn is_role_deleted(&self, id: RoleId) -> bool;

	fn is_role_deleted_by_name(&self, name: &str) -> bool;
}

pub trait TransactionalAuthenticationChanges {
	fn find_authentication_by_identity_and_method(
		&self,
		identity: IdentityId,
		method: &str,
	) -> Option<&Authentication>;

	fn is_authentication_deleted(&self, id: AuthenticationId) -> bool;

	fn is_authentication_deleted_by_identity_and_method(&self, identity: IdentityId, method: &str) -> bool;
}

pub trait TransactionalAuthenticationMethodChanges {
	fn find_authentication_method_by_name(&self, name: &str) -> Option<&AuthenticationMethod>;

	fn is_authentication_method_deleted_by_name(&self, name: &str) -> bool;
}

pub trait TransactionalGrantedRoleChanges {
	fn find_granted_roles_for_identity(&self, identity: IdentityId) -> Vec<&GrantedRole>;

	fn is_granted_role_deleted(&self, identity: IdentityId, role: RoleId) -> bool;
}

pub trait TransactionalIdentityAttributeChanges {
	fn find_identity_attribute_by_name(&self, name: &str) -> Option<&IdentityAttribute>;

	fn is_identity_attribute_deleted(&self, id: IdentityAttributeId) -> bool;

	fn is_identity_attribute_deleted_by_name(&self, name: &str) -> bool;
}

pub trait TransactionalIdentityAttributeValueChanges {
	fn find_identity_attribute_values_for_identity(&self, identity: IdentityId) -> Vec<&IdentityAttributeValue>;

	fn find_identity_attribute_values_for_attribute(
		&self,
		attribute: IdentityAttributeId,
	) -> Vec<&IdentityAttributeValue>;

	fn is_identity_attribute_value_deleted(&self, identity: IdentityId, attribute: IdentityAttributeId) -> bool;
}

pub trait TransactionalPolicyChanges {
	fn find_policy_by_name(&self, name: &str) -> Option<&Policy>;

	fn is_policy_deleted_by_name(&self, name: &str) -> bool;
}

pub trait TransactionalSourceChanges {
	fn find_source_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Source>;

	fn is_source_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalSinkChanges {
	fn find_sink_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Sink>;

	fn is_sink_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalWindowedViewGroupChanges {
	fn find_windowed_view_group_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&WindowedViewGroup>;

	fn is_windowed_view_group_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalDurableSubscriptionChanges {
	fn find_durable_subscription_by_name(&self, namespace: NamespaceId, name: &str)
	-> Option<&DurableSubscription>;

	fn is_durable_subscription_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool;
}

pub trait TransactionalMigrationChanges {
	fn find_migration_by_name(&self, name: &str) -> Option<&Migration>;
}

#[derive(Default, Debug, Clone)]
pub struct TransactionalCatalogChanges {
	pub txn_id: TransactionId,

	pub config: Vec<Change<Config>>,

	pub binding: Vec<Change<Binding>>,

	pub column_block: Vec<Change<ColumnBlock>>,

	pub dictionary: Vec<Change<Dictionary>>,

	pub flow: Vec<Change<FlowEntry>>,

	pub handler: Vec<Change<Handler>>,

	pub migration: Vec<Change<Migration>>,

	pub migration_event: Vec<Change<MigrationEvent>>,

	pub namespace: Vec<Change<Namespace>>,

	pub procedure: Vec<Change<Procedure>>,

	pub queue: Vec<Change<Queue>>,
	pub relationship: Vec<Change<Relationship>>,

	pub ringbuffer: Vec<Change<RingBuffer>>,

	pub series: Vec<Change<Series>>,

	pub sink: Vec<Change<Sink>>,

	pub source: Vec<Change<Source>>,
	pub sumtype: Vec<Change<SumType>>,

	pub test: Vec<Change<Test>>,

	pub table: Vec<Change<Table>>,

	pub identity: Vec<Change<Identity>>,

	pub authentication: Vec<Change<Authentication>>,

	pub authentication_method: Vec<Change<AuthenticationMethod>>,

	pub role: Vec<Change<Role>>,

	pub granted_role: Vec<Change<GrantedRole>>,

	pub identity_attribute: Vec<Change<IdentityAttribute>>,

	pub identity_attribute_value: Vec<Change<IdentityAttributeValue>>,

	pub policy: Vec<Change<Policy>>,

	pub policy_operations: Vec<(PolicyId, Vec<PolicyOperation>)>,

	pub view: Vec<Change<View>>,

	pub windowed_view_group: Vec<Change<WindowedViewGroup>>,

	pub durable_subscription: Vec<Change<DurableSubscription>>,

	pub row_settings: Vec<Change<(StorageId, RowSettings)>>,

	pub row_shape: Vec<RegisteredRowShape>,

	pub primary_key: Vec<Change<(ObjectId, PrimaryKey)>>,

	pub log: Vec<Operation>,
}

impl TransactionalCatalogChanges {
	pub fn has_catalog_changes(&self) -> bool {
		self.log.iter().any(|operation| {
			!matches!(
				operation,
				Operation::ColumnBlock { .. }
					| Operation::Test { .. } | Operation::Identity { .. }
					| Operation::Authentication { .. } | Operation::AuthenticationMethod { .. }
					| Operation::Role { .. } | Operation::GrantedRole { .. }
					| Operation::IdentityAttribute { .. }
					| Operation::IdentityAttributeValue { .. }
			)
		})
	}
}

#[derive(Debug, Clone)]
pub struct TableRowInsertion {
	pub table_id: TableId,
	pub row_number: RowNumber,
	pub encoded: EncodedBytes,
}

#[derive(Debug, Clone)]
pub struct QueueRowInsertion {
	pub queue_id: QueueId,
	pub partition: Partition,
	pub key_hash: Option<u64>,
	pub row_number: RowNumber,
	pub not_before: Option<DateTime>,
	pub encoded: EncodedBytes,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueueAckTransition {
	Done,
	Retry {
		backoff_until: DateTime,
	},
	Dead,
}

#[derive(Debug, Clone)]
pub struct QueueRowAck {
	pub queue_id: QueueId,
	pub partition: Partition,
	pub key_hash: Option<u64>,
	pub row_number: RowNumber,
	pub attempt: u32,
	pub transition: QueueAckTransition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventTimeAdvance {
	pub object: ObjectId,
	pub newest: DateTime,
}

impl EventTimeAdvance {
	pub fn of(object: ObjectId, time: &TimeSource, shape: &RowShape, rows: &[EncodedBytes]) -> Option<Self> {
		time.ts()?;
		let newest = rows.iter().filter_map(|row| shape.time(row)).max()?;
		Some(Self {
			object,
			newest,
		})
	}
}

#[derive(Debug, Clone)]
pub enum RowChange {
	TableInsert(TableRowInsertion),
	QueueInsert(QueueRowInsertion),
	QueueAck(QueueRowAck),
	EventTime(EventTimeAdvance),
}

#[cfg(test)]
mod tests;
