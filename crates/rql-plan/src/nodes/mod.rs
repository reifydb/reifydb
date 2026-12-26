// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod access;
pub mod create;
pub mod drop;
pub mod inline;
pub mod mutate;
pub mod security;

use std::{fmt, ops::Bound, sync::Arc};

use reifydb_model::{
	common::JoinType,
	interface::{
		catalog::namespace::Namespace,
		resolved::{
			ResolvedNamespace,
			buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
			column::ResolvedColumn,
			object::ResolvedObject,
			table::{ResolvedTable, ResolvedTableVirtual},
			view::ResolvedView,
		},
	},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, JoinWith, LookupWith, WindowWith},
	sort::SortKey,
	value::stats::BoundOp,
};
use reifydb_rql_expression::{AliasExpression, Expression, reference::VariableExpression};
use reifydb_rql_syntax::ast::ast::AstStatement;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value, constraint::TypeConstraint, dictionary::DictionaryId, partition::Partition, sumtype::SumTypeId,
		system_columns::SystemColumn, value_type::ValueType,
	},
};

use crate::{nodes::inline::InlineRows, query::QueryPlan};

pub const QUEUE_DEDUPLICATION_KEY_FIELD: &str = "__queue_deduplication_key";
pub const QUEUE_NOT_BEFORE_FIELD: &str = "__queue_not_before";
pub const QUEUE_CREATED_COLUMN: &str = "created";

#[derive(Debug, Clone)]
pub struct AssertBlockNode {
	pub rql: String,
	pub expect_error: bool,
	pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunTestsNode {
	pub scope: RunTestsScope,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RunTestsScope {
	All,
	Namespace(ResolvedNamespace),
	Single(ResolvedNamespace, String),
}

#[derive(Debug, Clone)]
pub struct MigrateNode {
	pub target: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RollbackMigrationNode {
	pub target: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DispatchNode {
	pub namespace: Namespace,
	pub on_sumtype_id: SumTypeId,
	pub variant_name: String,
	pub fields: Vec<(String, Expression)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VariableNode {
	pub variable_expr: VariableExpression,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageHalf {
	Post,
	Pre,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReturningScanNode {
	pub source: ResolvedObject,
	pub half: ImageHalf,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReturningNode {
	pub post: Box<QueryPlan>,
	pub pre: Option<Box<QueryPlan>>,
}

#[derive(Debug, Clone)]
pub enum ScalarNode {
	Expression(AliasExpression),
	Variable(VariableNode),
}

impl ScalarNode {
	pub fn into_query_plan(self) -> QueryPlan {
		match self {
			ScalarNode::Expression(alias) => QueryPlan::Map(MapNode {
				input: None,
				map: vec![Expression::Alias(alias)],
				forward: Vec::new(),
			}),
			ScalarNode::Variable(node) => QueryPlan::Variable(node),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct EnvironmentNode {}

#[derive(Debug, Clone)]
pub struct FunctionParameter {
	pub name: Fragment,

	pub type_constraint: Option<TypeConstraint>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AggregateNode {
	pub input: Box<QueryPlan>,
	pub by: Vec<Expression>,
	pub map: Vec<Expression>,
	pub with: AggregateWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChangesNode {
	pub input: Box<QueryPlan>,
	pub with: ChangesWith,
	pub fragment: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DistinctNode {
	pub input: Box<QueryPlan>,
	pub columns: Vec<ResolvedColumn>,
	pub with: DistinctWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssertNode {
	pub input: Option<Box<QueryPlan>>,
	pub conditions: Vec<Expression>,
	pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FilterNode {
	pub input: Box<QueryPlan>,
	pub conditions: Vec<Expression>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateNode {
	pub input: Box<QueryPlan>,
	pub conditions: Vec<Expression>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JoinInnerNode {
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JoinLeftNode {
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JoinNaturalNode {
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
	pub join_type: JoinType,
	pub fragment: Fragment,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LookupNode {
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub join_type: JoinType,
	pub with: LookupWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AppendQueryNode {
	pub fragment: Fragment,
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SortNode {
	pub input: Box<QueryPlan>,
	pub by: Vec<SortKey>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MapNode {
	pub input: Option<Box<QueryPlan>>,
	pub map: Vec<Expression>,
	pub forward: Vec<SystemColumn>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExtendNode {
	pub input: Option<Box<QueryPlan>>,
	pub extend: Vec<Expression>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PatchNode {
	pub input: Option<Box<QueryPlan>>,
	pub assignments: Vec<Expression>,
	pub forward: Vec<SystemColumn>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApplyNode {
	pub input: Option<Box<QueryPlan>>,
	pub operator: Fragment, // FIXME becomes OperatorIdentifier
	pub params: Vec<Expression>,
	pub with: ApplyWith,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InlineDataNode {
	pub rows: InlineRows,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IndexScanNode {
	pub source: ResolvedTable,
	pub index_name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RemoteScanNode {
	pub address: String,
	pub token: Option<String>,
	pub query: Arc<AstStatement>,
	pub local_namespace: String,
	pub remote_name: String,
	pub variables: Vec<String>,
	pub lifted: Arc<[Fragment]>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableScanNode {
	pub source: ResolvedTable,
	pub partition: Option<Partition>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ViewScanNode {
	pub source: ResolvedView,
	pub partition: Option<Partition>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PartitionKey {
	Constant(Value),
	Variable {
		variable: VariableExpression,
		ty: ValueType,
	},
	In(Vec<PartitionKey>),
	InList {
		variable: VariableExpression,
		ty: ValueType,
	},
	Dictionary {
		dictionary: DictionaryId,
		key: Box<PartitionKey>,
	},
	Range {
		start: Bound<Box<PartitionKey>>,
		end: Bound<Box<PartitionKey>>,
	},
	Prefix(Vec<PartitionKey>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionParameterScanNode {
	pub keys: Vec<PartitionKey>,
	pub scan: Box<QueryPlan>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SeriesBound {
	Constant(u64),
	Variable(VariableExpression),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ColumnBoundValue {
	Constant(Value),
	Variable(VariableExpression),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBoundNode {
	pub column: String,
	pub ty: ValueType,
	pub op: BoundOp,
	pub value: ColumnBoundValue,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesParameterScanNode {
	pub starts: Vec<SeriesBound>,
	pub ends: Vec<SeriesBound>,
	pub partition_keys: Option<Vec<PartitionKey>>,
	pub scan: Box<QueryPlan>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RingBufferScanNode {
	pub source: ResolvedRingBuffer,
	pub partition: Option<Partition>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueScanNode {
	pub source: ResolvedQueue,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DictionaryScanNode {
	pub source: ResolvedDictionary,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesScanNode {
	pub source: ResolvedSeries,
	pub key_range_start: Option<u64>,
	pub key_range_end: Option<u64>,
	pub variant_tag: Option<u8>,
	pub partition: Option<Partition>,
	pub column_bounds: Vec<ColumnBoundNode>,
	pub absorbed: Vec<Expression>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GeneratorNode {
	pub name: Fragment,
	pub expressions: Vec<Expression>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableVirtualScanNode {
	pub source: ResolvedTableVirtual,
	pub pushdown_context: Option<TableVirtualPushdownContext>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableVirtualPushdownContext {
	pub filters: Vec<Expression>,
	pub projections: Vec<Expression>,
	pub order_by: Vec<SortKey>,
	pub limit: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TakeLimit {
	Literal(usize),
	Variable(String),
}

impl fmt::Display for TakeLimit {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			TakeLimit::Literal(n) => write!(f, "{}", n),
			TakeLimit::Variable(name) => write!(f, "${}", name),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct TakeNode {
	pub input: Box<QueryPlan>,
	pub take: TakeLimit,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowNode {
	pub input: Option<Box<QueryPlan>>,
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub with: WindowWith,
	pub fragment: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RowPointLookupNode {
	pub source: ResolvedObject,
	pub keys: Vec<RowKey>,
	pub fallback: Box<QueryPlan>,
}

impl RowPointLookupNode {
	pub fn has_variable_key(&self) -> bool {
		self.keys.iter().any(|key| matches!(key, RowKey::Variable(_)))
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct RowRangeScanNode {
	pub source: ResolvedObject,
	pub start: RowKey,
	pub end: RowKey,
	pub fallback: Box<QueryPlan>,
}

impl RowRangeScanNode {
	pub fn has_variable_key(&self) -> bool {
		matches!(self.start, RowKey::Variable(_)) || matches!(self.end, RowKey::Variable(_))
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum RowKey {
	Constant(u64),
	Variable(VariableExpression),
}

#[derive(Debug, Clone, PartialEq)]
pub struct CallFunctionNode {
	pub name: Fragment,
	pub arguments: Vec<Expression>,
	pub is_procedure_call: bool,
}
