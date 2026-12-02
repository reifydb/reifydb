// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::Expression,
	interface::resolved::{
		buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
		table::ResolvedTable,
	},
};

use crate::query::QueryPlan;

#[derive(Debug, Clone)]
pub struct DeleteTableNode {
	pub input: Option<Box<QueryPlan>>,
	pub target: Option<ResolvedTable>,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct InsertTableNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedTable,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct InsertRingBufferNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct InsertQueueNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedQueue,
	pub has_deduplication: bool,
	pub has_not_before: bool,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct InsertDictionaryNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedDictionary,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct UpdateTableNode {
	pub input: Box<QueryPlan>,
	pub target: Option<ResolvedTable>,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct DeleteRingBufferNode {
	pub input: Option<Box<QueryPlan>>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct UpdateRingBufferNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct UpdateSeriesNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedSeries,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct InsertSeriesNode {
	pub input: Box<QueryPlan>,
	pub target: ResolvedSeries,
	pub returning: Option<Vec<Expression>>,
}

#[derive(Debug, Clone)]
pub struct DeleteSeriesNode {
	pub input: Option<Box<QueryPlan>>,
	pub target: ResolvedSeries,
	pub returning: Option<Vec<Expression>>,
}
