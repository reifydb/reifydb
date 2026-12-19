// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::stats::BoundOp;
use reifydb_rql_compiler::nodes::{ColumnBoundNode, ColumnBoundValue, SeriesScanNode};

pub(crate) fn series_scan_detail(node: &SeriesScanNode) -> String {
	let mut detail = format!("{}::{}", node.source.namespace().name(), node.source.name());
	let key = node
		.key_range_start
		.map(|start| format!(">= {}", start))
		.into_iter()
		.chain(node.key_range_end.map(|end| format!("< {}", end)))
		.collect::<Vec<_>>();
	if !key.is_empty() {
		detail.push_str(&format!(" key=[{}]", key.join(", ")));
	}
	if !node.column_bounds.is_empty() {
		let bounds = node.column_bounds.iter().map(column_bound_text).collect::<Vec<_>>();
		detail.push_str(&format!(" bounds=[{}]", bounds.join(", ")));
	}
	detail
}

fn column_bound_text(bound: &ColumnBoundNode) -> String {
	let value = match &bound.value {
		ColumnBoundValue::Constant(value) => value.to_string(),
		ColumnBoundValue::Variable(variable) => variable.fragment.text().to_string(),
	};
	format!("{} {} {}", bound.column, bound_op_text(bound.op), value)
}

fn bound_op_text(op: BoundOp) -> &'static str {
	match op {
		BoundOp::Equal => "=",
		BoundOp::LessThan => "<",
		BoundOp::LessThanEqual => "<=",
		BoundOp::GreaterThan => ">",
		BoundOp::GreaterThanEqual => ">=",
	}
}
