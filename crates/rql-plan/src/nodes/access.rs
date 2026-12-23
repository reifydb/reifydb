// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::resolved::{
	buffer::{ResolvedRingBuffer, ResolvedSeries},
	table::ResolvedTable,
	view::ResolvedView,
};
use reifydb_rql_expression::Expression;

#[derive(Debug, Clone, PartialEq)]
pub enum ScanSource {
	Table(ResolvedTable),
	View(ResolvedView),
	RingBuffer(ResolvedRingBuffer),
	Series(ResolvedSeries),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKind {
	Scan,
	RowKeys,
	RowRange,
	Partition,
	PartitionKeys,
	Series,
	SeriesParameter,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingAccessNode {
	pub conditions: Vec<Expression>,
	pub scan: ScanSource,
	pub kind: PathKind,
}
