// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::resolved::{
	buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
	table::ResolvedTable,
};
use reifydb_rql_expression::Expression;

use crate::plan::physical::PhysicalPlan;

#[derive(Debug)]
pub struct DeleteTableNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedTable,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct DeleteRingBufferNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct InsertTableNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedTable,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct InsertRingBufferNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct InsertQueueNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedQueue,
	pub deduplication_key: Option<Expression>,
	pub not_before: Option<Expression>,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct InsertDictionaryNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedDictionary,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct InsertSeriesNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedSeries,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct DeleteSeriesNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedSeries,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct UpdateTableNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedTable,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct UpdateRingBufferNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct UpdateSeriesNode {
	pub input: Box<PhysicalPlan>,
	pub target: ResolvedSeries,
	pub returning: Option<Box<PhysicalPlan>>,
}
