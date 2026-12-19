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
pub struct CreateDeferredViewNode<'bump> {
	pub view: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Vec<LogicalPlan<'bump>>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
}

#[derive(Debug)]
pub struct CreateDurableSubscriptionNode<'bump> {
	pub subscription: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Vec<LogicalPlan<'bump>>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub done: QueueDone,
	pub retry: QueueRetry,
}

#[derive(Debug)]
pub struct CreateDeferredWindowedViewGroupNode<'bump> {
	pub group: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage_kind: CompiledViewStorageKind,
	pub members: Vec<WindowedViewGroupMember<'bump>>,
}

#[derive(Debug)]
pub struct WindowedViewGroupMember<'bump> {
	pub view: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub duration: Duration,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub as_clause: Vec<LogicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct CreateTransactionalViewNode<'bump> {
	pub view: MaybeQualifiedTransactionalViewIdentifier<'bump>,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Vec<LogicalPlan<'bump>>,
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
pub struct CreateSequenceNode<'bump> {
	pub sequence: MaybeQualifiedSequenceIdentifier<'bump>,
	pub if_not_exists: bool,
}

#[derive(Debug)]
pub struct CreateTableNode<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub if_not_exists: bool,
	pub columns: Vec<TableColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
}

#[derive(Debug)]
pub struct CreateQueueNode<'bump> {
	pub queue: MaybeQualifiedQueueIdentifier<'bump>,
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
pub struct CreateRingBufferNode<'bump> {
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier<'bump>,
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
pub struct CreateDictionaryNode<'bump> {
	pub dictionary: MaybeQualifiedDictionaryIdentifier<'bump>,
	pub if_not_exists: bool,
	pub value_type: AstType<'bump>,
	pub id_type: AstType<'bump>,
}

#[derive(Debug)]
pub struct CreateSumTypeNode<'bump> {
	pub name: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub if_not_exists: bool,
	pub variants: Vec<AstVariant<'bump>>,
}

#[derive(Debug)]
pub struct CreateProcedureNode<'bump> {
	pub procedure: MaybeQualifiedProcedureIdentifier<'bump>,
	pub params: Vec<AstProcedureParam<'bump>>,
	pub body_source: String,

	pub on_event: Option<MaybeQualifiedSumTypeIdentifier<'bump>>,

	pub on_variant: Option<Fragment>,

	pub is_test: bool,
	pub run_as: RunAs,
}

#[derive(Debug)]
pub struct CreateTestNode<'bump> {
	pub test: MaybeQualifiedTestIdentifier<'bump>,
	pub cases: Option<String>,
	pub body_source: String,
}

#[derive(Debug)]
pub struct CreateSeriesNode<'bump> {
	pub series: MaybeQualifiedSeriesIdentifier<'bump>,
	pub columns: Vec<SeriesColumnToCreate>,
	pub tag: Option<MaybeQualifiedSumTypeIdentifier<'bump>>,
	pub key: SeriesKey,
	pub partition_by: Vec<PartitionColumn>,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub time: TimeSource,
	pub encoding: Option<AstSeriesEncoding<'bump>>,
}

#[derive(Debug)]
pub struct CreateEventNode<'bump> {
	pub name: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub variants: Vec<AstVariant<'bump>>,
}

#[derive(Debug)]
pub struct CreateSourceNode<'bump> {
	pub name: MaybeQualifiedSourceIdentifier<'bump>,
	pub connector: Fragment,
	pub config: Vec<AstConfigPair<'bump>>,
	pub target: MaybeQualifiedIdentifier<'bump>,
}

#[derive(Debug)]
pub struct CreateSinkNode<'bump> {
	pub name: MaybeQualifiedSinkIdentifier<'bump>,
	pub source: MaybeQualifiedIdentifier<'bump>,
	pub connector: Fragment,
	pub config: Vec<AstConfigPair<'bump>>,
}

#[derive(Debug)]
pub struct CreateBindingNode<'bump> {
	pub name: MaybeQualifiedBindingIdentifier<'bump>,
	pub procedure: MaybeQualifiedProcedureIdentifier<'bump>,
	pub protocol: AstBindingProtocol<'bump>,
}

#[derive(Debug)]
pub struct CreateRelationshipNode<'bump> {
	pub name: Fragment,
	pub source: MaybeQualifiedTableIdentifier<'bump>,
	pub source_column: Fragment,
	pub target: MaybeQualifiedTableIdentifier<'bump>,
	pub target_column: Fragment,
	pub junction: Option<RelationshipJunctionNode<'bump>>,
	pub cardinality: AstRelationshipCardinality,
}

#[derive(Debug)]
pub struct RelationshipJunctionNode<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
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
pub enum RunTestsNode<'bump> {
	All,
	Namespace(MaybeQualifiedNamespaceIdentifier<'bump>),
	Single(MaybeQualifiedTestIdentifier<'bump>),
}
