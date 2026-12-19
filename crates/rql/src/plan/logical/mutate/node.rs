// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::collections::Vec as BumpVec;
use reifydb_core::expression::Expression;
use reifydb_rql_frontend::{
	ast::identifier::{
		MaybeQualifiedDictionaryIdentifier, MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
		MaybeQualifiedSeriesIdentifier, MaybeQualifiedTableIdentifier,
	},
	bump::BumpBox,
};

use crate::plan::logical::LogicalPlan;

#[derive(Debug)]
pub struct DeleteTableNode<'bump> {
	pub target: MaybeQualifiedTableIdentifier<'bump>,
	pub input: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct DeleteRingBufferNode<'bump> {
	pub target: MaybeQualifiedRingBufferIdentifier<'bump>,
	pub input: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertTableNode<'bump> {
	pub target: MaybeQualifiedTableIdentifier<'bump>,
	pub source: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertRingBufferNode<'bump> {
	pub target: MaybeQualifiedRingBufferIdentifier<'bump>,
	pub source: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertQueueNode<'bump> {
	pub target: MaybeQualifiedQueueIdentifier<'bump>,
	pub source: BumpBox<'bump, LogicalPlan<'bump>>,
	pub deduplication_key: Option<Expression>,
	pub not_before: Option<Expression>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertDictionaryNode<'bump> {
	pub target: MaybeQualifiedDictionaryIdentifier<'bump>,
	pub source: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct InsertSeriesNode<'bump> {
	pub target: MaybeQualifiedSeriesIdentifier<'bump>,
	pub source: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct DeleteSeriesNode<'bump> {
	pub target: MaybeQualifiedSeriesIdentifier<'bump>,
	pub input: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct UpdateTableNode<'bump> {
	pub target: MaybeQualifiedTableIdentifier<'bump>,
	pub input: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct UpdateRingBufferNode<'bump> {
	pub target: MaybeQualifiedRingBufferIdentifier<'bump>,
	pub input: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct UpdateSeriesNode<'bump> {
	pub target: MaybeQualifiedSeriesIdentifier<'bump>,
	pub input: BumpBox<'bump, LogicalPlan<'bump>>,
	pub returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}
