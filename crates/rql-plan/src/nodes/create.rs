// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::{
	queue::QueueColumnToCreate, ringbuffer::RingBufferColumnToCreate, series::SeriesColumnToCreate,
	table::TableColumnToCreate, view::ViewColumnToCreate,
};
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{
			binding::{BindingFormat, BindingProtocol},
			id::{
				column::ColumnId,
				object::{NamespaceId, TableId},
				routine::ProcedureId,
			},
			namespace::Namespace,
			partition::PartitionColumn,
			procedure::{ProcedureParam, RqlTrigger, RunAs},
			property::ColumnPropertyKind,
			queue::{QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry},
			relationship::RelationshipCardinality,
			ringbuffer::EvictionVisibility,
			series::{SeriesEncoding, SeriesKey},
		},
		resolved::{ResolvedNamespace, column::ResolvedColumn, meta::ResolvedSequence},
	},
	row::Ttl,
	sort::SortDirection,
};
use reifydb_rql_expression::Expression;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, duration::Duration, sumtype::SumTypeId, value_type::ValueType},
};

use crate::query::QueryPlan;

#[derive(Debug, Clone)]
pub struct PrimaryKeyColumn {
	pub column: Fragment,
	pub order: Option<SortDirection>,
}

#[derive(Debug, Clone)]
pub enum CompiledViewStorageKind {
	Table {
		partition_by: Vec<PartitionColumn>,
	},
	RingBuffer {
		capacity: u64,
		partition_by: Vec<PartitionColumn>,
	},
	Series {
		key: SeriesKey,
		partition_by: Vec<PartitionColumn>,
	},
	Queue {
		partition_by: Vec<PartitionColumn>,
		dispatch: QueueDispatch,
		done: QueueDone,
		retry: QueueRetry,
	},
}

#[derive(Debug, Clone)]
pub struct CreateDeferredViewNode {
	pub namespace: Namespace, // FIXME REsolvedNamespace
	pub view: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Box<QueryPlan>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
}

#[derive(Debug, Clone)]
pub struct CreateDurableSubscriptionNode {
	pub namespace: Namespace,
	pub subscription: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Box<QueryPlan>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub done: QueueDone,
	pub retry: QueueRetry,
}

#[derive(Debug, Clone)]
pub struct CreateDeferredWindowedViewGroupNode {
	pub namespace: Namespace,
	pub group: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage_kind: CompiledViewStorageKind,
	pub members: Vec<WindowedViewGroupMember>,
}

#[derive(Debug, Clone)]
pub struct WindowedViewGroupMember {
	pub namespace: Option<Namespace>,
	pub view: Fragment,
	pub duration: Duration,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub as_clause: QueryPlan,
}

#[derive(Debug, Clone)]
pub struct CreateTransactionalViewNode {
	pub namespace: Namespace, // FIXME REsolvedNamespace
	pub view: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Box<QueryPlan>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
}

#[derive(Debug, Clone)]
pub struct CreateNamespaceNode {
	pub segments: Vec<Fragment>,
	pub if_not_exists: bool,
}

#[derive(Debug, Clone)]
pub struct CreateRemoteNamespaceNode {
	pub segments: Vec<Fragment>,
	pub if_not_exists: bool,
	pub grpc: Fragment,
	pub token: Option<Fragment>,
}

#[derive(Debug, Clone)]
pub struct AlterRemoteNamespaceNode {
	pub namespace: Fragment,
	pub grpc: Fragment,
}

#[derive(Debug, Clone)]
pub struct CreateTableNode {
	pub namespace: ResolvedNamespace,
	pub table: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<TableColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
}

#[derive(Debug, Clone)]
pub struct CreateRingBufferNode {
	pub namespace: ResolvedNamespace,
	pub ringbuffer: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<RingBufferColumnToCreate>,
	pub capacity: u64,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
}

#[derive(Debug, Clone)]
pub struct CreateQueueNode {
	pub namespace: ResolvedNamespace,
	pub queue: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<QueueColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub deduplicate: Option<QueueDeduplicate>,
	pub done: QueueDone,
	pub retry: QueueRetry,
	pub time: TimeSource,
}

#[derive(Debug, Clone)]
pub struct CreateDictionaryNode {
	pub namespace: Namespace,
	pub dictionary: Fragment,
	pub if_not_exists: bool,
	pub value_type: ValueType,
	pub id_type: ValueType,
}

#[derive(Debug, Clone)]
pub struct CreateSumTypeNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub if_not_exists: bool,
	pub variants: Vec<CreateSumTypeVariant>,
}

#[derive(Debug, Clone)]
pub struct CreateSumTypeVariant {
	pub name: String,
	pub columns: Vec<CreateSumTypeColumn>,
}

#[derive(Debug, Clone)]
pub struct CreateSumTypeColumn {
	pub name: String,
	pub column_type: TypeConstraint,
}

#[derive(Debug, Clone)]
pub struct AlterSequenceNode {
	pub sequence: ResolvedSequence,
	pub column: ResolvedColumn,
	pub value: Expression,
}

#[derive(Debug, Clone)]
pub struct AlterTableNode {
	pub namespace: ResolvedNamespace,
	pub table: Fragment,
	pub action: AlterTableAction,
}

#[derive(Debug, Clone)]
pub enum AlterTableAction {
	AddColumn {
		column: TableColumnToCreate,
	},
	DropColumn {
		column: Fragment,
	},
	RenameColumn {
		old_name: Fragment,
		new_name: Fragment,
	},
	DropPartition {
		values: Vec<(String, String)>,
		remove_registry: bool,
	},
}

#[derive(Debug, Clone)]
pub struct CreatePrimaryKeyNode {
	pub namespace: ResolvedNamespace,
	pub table: Fragment,
	pub columns: Vec<PrimaryKeyColumn>,
}

#[derive(Debug, Clone)]
pub struct CreateProcedureNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub params: Vec<ProcedureParam>,
	pub body_source: String,

	pub trigger: RqlTrigger,
	pub is_test: bool,
	pub run_as: RunAs,
}

#[derive(Debug, Clone)]
pub struct CreateSeriesNode {
	pub namespace: ResolvedNamespace,
	pub series: Fragment,
	pub columns: Vec<SeriesColumnToCreate>,
	pub tag: Option<SumTypeId>,
	pub key: SeriesKey,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
	pub encoding: Option<(Fragment, SeriesEncoding)>,
}

#[derive(Debug, Clone)]
pub struct CreateEventNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub variants: Vec<CreateSumTypeVariant>,
}

#[derive(Debug, Clone)]
pub struct ConfigPair {
	pub key: Fragment,
	pub value: Fragment,
}

#[derive(Debug, Clone)]
pub struct CreateSourceNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub connector: Fragment,
	pub config: Vec<ConfigPair>,
	pub target_namespace: Namespace,
	pub target_name: Fragment,
}

#[derive(Debug, Clone)]
pub struct CreateSinkNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub source_namespace: Namespace,
	pub source_name: Fragment,
	pub connector: Fragment,
	pub config: Vec<ConfigPair>,
}

#[derive(Debug, Clone)]
pub struct CreateBindingNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub procedure_id: ProcedureId,
	pub protocol: BindingProtocol,
	pub format: BindingFormat,
}

#[derive(Debug, Clone)]
pub struct RelationshipJunction {
	pub table: TableId,
	pub source_column: ColumnId,
	pub target_column: ColumnId,
}

#[derive(Debug, Clone)]
pub struct CreateRelationshipNode {
	pub namespace: NamespaceId,
	pub name: Fragment,
	pub source_table: TableId,
	pub source_column: ColumnId,
	pub target_table: TableId,
	pub target_column: ColumnId,
	pub junction: Option<RelationshipJunction>,
	pub cardinality: RelationshipCardinality,
}

#[derive(Debug, Clone)]
pub struct CreateTestNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub cases: Option<String>,
	pub body_source: String,
}

#[derive(Debug, Clone)]
pub struct CreateMigrationNode {
	pub name: String,
	pub body_source: String,
	pub rollback_body_source: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CreateColumnPropertyNode {
	pub namespace: ResolvedNamespace,
	pub table: Fragment,
	pub column: Fragment,
	pub properties: Vec<ColumnPropertyKind>,
}
