// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	authentication::AuthenticationId,
	authentication_method::AuthenticationMethodId,
	config::ConfigKey,
	flow::FlowId,
	id::{
		buffer::{QueueId, RingBufferId, SeriesId},
		column::ColumnBlockId,
		connector::{BindingId, SinkId, SourceId},
		object::{DurableSubscriptionId, NamespaceId, RelationshipId, TableId, ViewId, WindowedViewGroupId},
		routine::{HandlerId, MigrationEventId, MigrationId, ProcedureId, TestId},
	},
	identity::{IdentityAttributeId, RoleId},
	object::ObjectId,
	policy::PolicyId,
};
use reifydb_value::value::{dictionary::DictionaryId, identity::IdentityId, sumtype::SumTypeId};

use crate::change::entry::OperationType;

#[derive(Debug, Clone)]
pub enum Operation {
	Binding {
		id: BindingId,
		op: OperationType,
	},
	ColumnBlock {
		id: ColumnBlockId,
		op: OperationType,
	},
	Config {
		key: ConfigKey,
		op: OperationType,
	},
	Dictionary {
		id: DictionaryId,
		op: OperationType,
	},
	Flow {
		id: FlowId,
		op: OperationType,
	},
	Handler {
		id: HandlerId,
		op: OperationType,
	},
	Migration {
		id: MigrationId,
		op: OperationType,
	},
	MigrationEvent {
		id: MigrationEventId,
		op: OperationType,
	},
	Namespace {
		id: NamespaceId,
		op: OperationType,
	},
	Procedure {
		id: ProcedureId,
		op: OperationType,
	},
	Queue {
		id: QueueId,
		op: OperationType,
	},
	Relationship {
		id: RelationshipId,
		op: OperationType,
	},
	RingBuffer {
		id: RingBufferId,
		op: OperationType,
	},
	Series {
		id: SeriesId,
		op: OperationType,
	},
	Sink {
		id: SinkId,
		op: OperationType,
	},
	Source {
		id: SourceId,
		op: OperationType,
	},
	SumType {
		id: SumTypeId,
		op: OperationType,
	},
	Test {
		id: TestId,
		op: OperationType,
	},
	Table {
		id: TableId,
		op: OperationType,
	},
	Identity {
		id: IdentityId,
		op: OperationType,
	},
	Authentication {
		id: AuthenticationId,
		op: OperationType,
	},
	AuthenticationMethod {
		id: AuthenticationMethodId,
		op: OperationType,
	},
	Role {
		id: RoleId,
		op: OperationType,
	},
	GrantedRole {
		identity: IdentityId,
		role: RoleId,
		op: OperationType,
	},
	IdentityAttribute {
		id: IdentityAttributeId,
		op: OperationType,
	},
	IdentityAttributeValue {
		identity: IdentityId,
		attribute: IdentityAttributeId,
		op: OperationType,
	},
	Policy {
		id: PolicyId,
		op: OperationType,
	},
	View {
		id: ViewId,
		op: OperationType,
	},
	WindowedViewGroup {
		id: WindowedViewGroupId,
		op: OperationType,
	},
	DurableSubscription {
		id: DurableSubscriptionId,
		op: OperationType,
	},
	Ttl {
		object: ObjectId,
		op: OperationType,
	},
	PrimaryKey {
		object: ObjectId,
		op: OperationType,
	},
}
