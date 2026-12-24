// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::time::Duration;

use reifydb_model::internal_error;
use reifydb_value::error::ValueError;

use super::NodeStats;
use crate::vm::volcano::query::QueryNode;

#[derive(Clone, Debug)]
pub(crate) struct ReportRow {
	pub(crate) idx: u64,
	pub(crate) depth: u64,
	pub(crate) parent: Option<u64>,
	pub(crate) kind: &'static str,
	pub(crate) detail: String,
	pub(crate) rows_out: u64,
	pub(crate) calls: u64,
	pub(crate) ranges: u64,
	pub(crate) gets: u64,
	pub(crate) time: Duration,
	pub(crate) total_ranges: u64,
	pub(crate) total_gets: u64,
	pub(crate) total_time: Duration,
	pub(crate) compile_ranges: u64,
	pub(crate) compile_gets: u64,
	pub(crate) partitions: Option<u64>,
	pub(crate) spans: Option<u64>,
}

pub(crate) fn report(root: &dyn QueryNode) -> Result<Vec<ReportRow>, ValueError> {
	let mut rows = Vec::new();
	visit(root, 0, None, &mut rows)?;
	Ok(rows)
}

fn visit(node: &dyn QueryNode, depth: u64, parent: Option<u64>, rows: &mut Vec<ReportRow>) -> Result<(), ValueError> {
	let stats = stats_of(node)?;
	let children = node.children();
	let mut child_ranges = 0u64;
	let mut child_gets = 0u64;
	let mut child_time = Duration::ZERO;
	for child in &children {
		let child = stats_of(*child)?;
		child_ranges += child.total.ranges;
		child_gets += child.total.keys_read();
		child_time += child.total_time;
	}
	let (kind, detail) = node.describe();
	let idx = rows.len() as u64;
	rows.push(ReportRow {
		idx,
		depth,
		parent,
		kind,
		detail,
		rows_out: stats.rows_out,
		calls: stats.calls,
		ranges: own(kind, stats.total.ranges, child_ranges)?,
		gets: own(kind, stats.total.keys_read(), child_gets)?,
		time: stats.total_time.saturating_sub(child_time),
		total_ranges: stats.total.ranges,
		total_gets: stats.total.keys_read(),
		total_time: stats.total_time,
		compile_ranges: stats.compile.ranges,
		compile_gets: stats.compile.keys_read(),
		partitions: stats.partitions,
		spans: stats.spans,
	});
	for child in children {
		visit(child, depth + 1, Some(idx), rows)?;
	}
	Ok(())
}

fn stats_of(node: &dyn QueryNode) -> Result<&NodeStats, ValueError> {
	node.analyzed()
		.ok_or_else(|| internal_error!("node {} was built without the analyze wrapper", node.describe().0))
}

fn own(kind: &str, total: u64, children: u64) -> Result<u64, ValueError> {
	total.checked_sub(children).ok_or_else(|| {
		internal_error!("node {} counted {} storage calls but its children counted {}", kind, total, children)
	})
}
