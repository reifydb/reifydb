// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::resolved::{
	buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
	table::ResolvedTable,
};
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::bump::BumpBox;

use crate::plan::physical::PhysicalPlan;

#[derive(Debug)]
pub struct DeleteTableNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedTable,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct DeleteRingBufferNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertTableNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedTable,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertRingBufferNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertQueueNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedQueue,
	pub deduplication_key: Option<Expression>,
	pub not_before: Option<Expression>,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertDictionaryNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedDictionary,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertSeriesNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedSeries,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct DeleteSeriesNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedSeries,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct UpdateTableNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedTable,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct UpdateRingBufferNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedRingBuffer,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct UpdateSeriesNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub target: ResolvedSeries,
	pub returning: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
}
