// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::ast::identifier::{
	MaybeQualifiedDictionaryIdentifier, MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
	MaybeQualifiedSeriesIdentifier, MaybeQualifiedTableIdentifier,
};

use crate::plan::logical::LogicalPlan;

#[derive(Debug)]
pub struct DeleteTableNode {
	pub target: MaybeQualifiedTableIdentifier,
	pub input: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct DeleteRingBufferNode {
	pub target: MaybeQualifiedRingBufferIdentifier,
	pub input: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct InsertTableNode {
	pub target: MaybeQualifiedTableIdentifier,
	pub source: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct InsertRingBufferNode {
	pub target: MaybeQualifiedRingBufferIdentifier,
	pub source: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct InsertQueueNode {
	pub target: MaybeQualifiedQueueIdentifier,
	pub source: Box<LogicalPlan>,
	pub deduplication_key: Option<Expression>,
	pub not_before: Option<Expression>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct InsertDictionaryNode {
	pub target: MaybeQualifiedDictionaryIdentifier,
	pub source: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct InsertSeriesNode {
	pub target: MaybeQualifiedSeriesIdentifier,
	pub source: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct DeleteSeriesNode {
	pub target: MaybeQualifiedSeriesIdentifier,
	pub input: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct UpdateTableNode {
	pub target: MaybeQualifiedTableIdentifier,
	pub input: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct UpdateRingBufferNode {
	pub target: MaybeQualifiedRingBufferIdentifier,
	pub input: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct UpdateSeriesNode {
	pub target: MaybeQualifiedSeriesIdentifier,
	pub input: Box<LogicalPlan>,
	pub returning: Option<Vec<LogicalPlan>>,
}
