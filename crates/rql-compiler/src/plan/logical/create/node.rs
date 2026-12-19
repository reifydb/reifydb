// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::{
	queue::QueueColumnToCreate, ringbuffer::RingBufferColumnToCreate, series::SeriesColumnToCreate,
	table::TableColumnToCreate, view::ViewColumnToCreate,
};
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		partition::PartitionColumn,
		procedure::RunAs,
		queue::{QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry},
		ringbuffer::EvictionVisibility,
		series::SeriesKey,
	},
	row::Ttl,
	sort::SortDirection,
};
use reifydb_rql_plan::nodes::create::CompiledViewStorageKind;
use reifydb_rql_syntax::ast::{
	ast::{
		column::AstType,
		create::{AstBindingProtocol, AstConfigPair, AstRelationshipCardinality},
		create_object::{AstProcedureParam, AstSeriesEncoding, AstVariant},
	},
	identifier::{
		MaybeQualifiedBindingIdentifier, MaybeQualifiedDeferredViewIdentifier,
		MaybeQualifiedDictionaryIdentifier, MaybeQualifiedIdentifier, MaybeQualifiedNamespaceIdentifier,
		MaybeQualifiedProcedureIdentifier, MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
		MaybeQualifiedSequenceIdentifier, MaybeQualifiedSeriesIdentifier, MaybeQualifiedSinkIdentifier,
		MaybeQualifiedSourceIdentifier, MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier,
		MaybeQualifiedTestIdentifier, MaybeQualifiedTransactionalViewIdentifier,
	},
};
use reifydb_value::{fragment::Fragment, value::duration::Duration};

use crate::plan::logical::LogicalPlan;

#[derive(Debug)]
pub struct CreateDeferredViewNode {
	pub view: MaybeQualifiedDeferredViewIdentifier,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Vec<LogicalPlan>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
}

#[derive(Debug)]
pub struct CreateDurableSubscriptionNode {
	pub subscription: MaybeQualifiedDeferredViewIdentifier,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Vec<LogicalPlan>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub done: QueueDone,
	pub retry: QueueRetry,
}

#[derive(Debug)]
pub struct CreateDeferredWindowedViewGroupNode {
	pub group: MaybeQualifiedDeferredViewIdentifier,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage_kind: CompiledViewStorageKind,
	pub members: Vec<WindowedViewGroupMember>,
}

#[derive(Debug)]
pub struct WindowedViewGroupMember {
	pub view: MaybeQualifiedDeferredViewIdentifier,
	pub duration: Duration,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub as_clause: Vec<LogicalPlan>,
}

#[derive(Debug)]
pub struct CreateTransactionalViewNode {
	pub view: MaybeQualifiedTransactionalViewIdentifier,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Vec<LogicalPlan>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
}

#[derive(Debug)]
pub struct CreateNamespaceNode {
	pub segments: Vec<Fragment>,
	pub if_not_exists: bool,
}

#[derive(Debug)]
pub struct CreateRemoteNamespaceNode {
	pub segments: Vec<Fragment>,
	pub if_not_exists: bool,
	pub grpc: Fragment,
	pub token: Option<Fragment>,
}

#[derive(Debug)]
pub struct CreateSequenceNode {
	pub sequence: MaybeQualifiedSequenceIdentifier,
	pub if_not_exists: bool,
}

#[derive(Debug)]
pub struct CreateTableNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub if_not_exists: bool,
	pub columns: Vec<TableColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
}

#[derive(Debug)]
pub struct CreateQueueNode {
	pub queue: MaybeQualifiedQueueIdentifier,
	pub if_not_exists: bool,
	pub columns: Vec<QueueColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub deduplicate: Option<QueueDeduplicate>,
	pub done: QueueDone,
	pub retry: QueueRetry,
	pub time: TimeSource,
}

#[derive(Debug)]
pub struct CreateRingBufferNode {
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier,
	pub if_not_exists: bool,
	pub columns: Vec<RingBufferColumnToCreate>,
	pub capacity: u64,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
}

#[derive(Debug)]
pub struct CreateDictionaryNode {
	pub dictionary: MaybeQualifiedDictionaryIdentifier,
	pub if_not_exists: bool,
	pub value_type: AstType,
	pub id_type: AstType,
}

#[derive(Debug)]
pub struct CreateSumTypeNode {
	pub name: MaybeQualifiedSumTypeIdentifier,
	pub if_not_exists: bool,
	pub variants: Vec<AstVariant>,
}

#[derive(Debug)]
pub struct CreateProcedureNode {
	pub procedure: MaybeQualifiedProcedureIdentifier,
	pub params: Vec<AstProcedureParam>,
	pub body_source: String,

	pub on_event: Option<MaybeQualifiedSumTypeIdentifier>,

	pub on_variant: Option<Fragment>,

	pub is_test: bool,
	pub run_as: RunAs,
}

#[derive(Debug)]
pub struct CreateTestNode {
	pub test: MaybeQualifiedTestIdentifier,
	pub cases: Option<String>,
	pub body_source: String,
}

#[derive(Debug)]
pub struct CreateSeriesNode {
	pub series: MaybeQualifiedSeriesIdentifier,
	pub columns: Vec<SeriesColumnToCreate>,
	pub tag: Option<MaybeQualifiedSumTypeIdentifier>,
	pub key: SeriesKey,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
	pub encoding: Option<AstSeriesEncoding>,
}

#[derive(Debug)]
pub struct CreateEventNode {
	pub name: MaybeQualifiedSumTypeIdentifier,
	pub variants: Vec<AstVariant>,
}

#[derive(Debug)]
pub struct CreateSourceNode {
	pub name: MaybeQualifiedSourceIdentifier,
	pub connector: Fragment,
	pub config: Vec<AstConfigPair>,
	pub target: MaybeQualifiedIdentifier,
}

#[derive(Debug)]
pub struct CreateSinkNode {
	pub name: MaybeQualifiedSinkIdentifier,
	pub source: MaybeQualifiedIdentifier,
	pub connector: Fragment,
	pub config: Vec<AstConfigPair>,
}

#[derive(Debug)]
pub struct CreateBindingNode {
	pub name: MaybeQualifiedBindingIdentifier,
	pub procedure: MaybeQualifiedProcedureIdentifier,
	pub protocol: AstBindingProtocol,
}

#[derive(Debug)]
pub struct CreateRelationshipNode {
	pub name: Fragment,
	pub source: MaybeQualifiedTableIdentifier,
	pub source_column: Fragment,
	pub target: MaybeQualifiedTableIdentifier,
	pub target_column: Fragment,
	pub junction: Option<RelationshipJunctionNode>,
	pub cardinality: AstRelationshipCardinality,
}

#[derive(Debug)]
pub struct RelationshipJunctionNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub source_column: Fragment,
	pub target_column: Fragment,
}

#[derive(Debug)]
pub struct CreateMigrationNode {
	pub name: String,
	pub body_source: String,
	pub rollback_body_source: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PrimaryKeyColumn {
	pub column: Fragment,
	pub order: Option<SortDirection>,
}

#[derive(Debug)]
pub struct IndexColumn {
	pub column: Fragment,
	pub order: Option<SortDirection>,
}

#[derive(Debug)]
pub struct MigrateNode {
	pub target: Option<String>,
}

#[derive(Debug)]
pub struct RollbackMigrationNode {
	pub target: Option<String>,
}

#[derive(Debug)]
pub enum RunTestsNode {
	All,
	Namespace(MaybeQualifiedNamespaceIdentifier),
	Single(MaybeQualifiedTestIdentifier),
}
