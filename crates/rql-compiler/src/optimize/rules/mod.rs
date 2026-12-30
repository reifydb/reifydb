// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{Expression, constant::ConstantExpression, name::column_refs};
use reifydb_rql_plan::logical::{ExtendNode, FilterNode, MapNode};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::value::{Value, system_columns::SystemColumn};

use crate::plan::logical::tree::QueryTree;

type Input = Box<QueryTree>;

pub(crate) fn optimize_tree(tree: QueryTree) -> QueryTree {
	match map_inputs(tree) {
		QueryTree::Filter {
			node,
			input,
		} if is_true(&node.condition) => *input,
		QueryTree::Filter {
			node,
			input,
		} => push_filter(node, input),
		other => other,
	}
}

fn push_filter(filter: FilterNode, input: Input) -> QueryTree {
	if blocks_moving(&filter) {
		return QueryTree::Filter {
			node: filter,
			input,
		};
	}
	match *input {
		QueryTree::Map {
			node,
			input: Some(inner),
		} if passes_map(&filter, &node) => QueryTree::Map {
			node,
			input: Some(Box::new(push_filter(filter, inner))),
		},
		QueryTree::Extend {
			node,
			input: Some(inner),
		} if passes_extend(&filter, &node) => QueryTree::Extend {
			node,
			input: Some(Box::new(push_filter(filter, inner))),
		},
		QueryTree::Order {
			node,
			input: inner,
		} => QueryTree::Order {
			node,
			input: Box::new(push_filter(filter, inner)),
		},
		other => QueryTree::Filter {
			node: filter,
			input: Box::new(other),
		},
	}
}

fn blocks_moving(filter: &FilterNode) -> bool {
	filter.condition.exists(|e| matches!(e, Expression::AccessSource(_)))
}

fn passes_map(filter: &FilterNode, map: &MapNode) -> bool {
	column_refs(&filter.condition).iter().all(|r| {
		let name = r.name.text();
		SystemColumn::from_name(name).is_some()
			|| map.map.iter().any(|e| matches!(e, Expression::Column(c) if c.0.name.text() == name))
	})
}

fn passes_extend(filter: &FilterNode, extend: &ExtendNode) -> bool {
	let written: Vec<_> = extend.extend.iter().map(display_label).collect();
	column_refs(&filter.condition).iter().all(|r| written.iter().all(|w| w.text() != r.name.text()))
}

fn opt(input: Input) -> Input {
	Box::new(optimize_tree(*input))
}

fn opt_some(input: Option<Input>) -> Option<Input> {
	input.map(|input| opt(input))
}

fn map_inputs(tree: QueryTree) -> QueryTree {
	match tree {
		QueryTree::Aggregate {
			node,
			input,
		} => QueryTree::Aggregate {
			node,
			input: opt(input),
		},
		QueryTree::Filter {
			node,
			input,
		} => QueryTree::Filter {
			node,
			input: opt(input),
		},
		QueryTree::Gate {
			node,
			input,
		} => QueryTree::Gate {
			node,
			input: opt(input),
		},
		QueryTree::Order {
			node,
			input,
		} => QueryTree::Order {
			node,
			input: opt(input),
		},
		QueryTree::Distinct {
			node,
			input,
		} => QueryTree::Distinct {
			node,
			input: opt(input),
		},
		QueryTree::Changes {
			node,
			input,
		} => QueryTree::Changes {
			node,
			input: opt(input),
		},
		QueryTree::Take {
			node,
			input,
		} => QueryTree::Take {
			node,
			input: opt(input),
		},
		QueryTree::Assert {
			node,
			input,
		} => QueryTree::Assert {
			node,
			input: opt_some(input),
		},
		QueryTree::Map {
			node,
			input,
		} => QueryTree::Map {
			node,
			input: opt_some(input),
		},
		QueryTree::Extend {
			node,
			input,
		} => QueryTree::Extend {
			node,
			input: opt_some(input),
		},
		QueryTree::Patch {
			node,
			input,
		} => QueryTree::Patch {
			node,
			input: opt_some(input),
		},
		QueryTree::Apply {
			node,
			input,
		} => QueryTree::Apply {
			node,
			input: opt_some(input),
		},
		QueryTree::Window {
			node,
			input,
		} => QueryTree::Window {
			node,
			input: opt_some(input),
		},
		QueryTree::JoinInner {
			on,
			alias,
			with,
			input,
			right,
		} => QueryTree::JoinInner {
			on,
			alias,
			with,
			input: opt(input),
			right: opt(right),
		},
		QueryTree::Returning {
			post,
			pre,
		} => QueryTree::Returning {
			post: opt(post),
			pre: opt_some(pre),
		},
		QueryTree::JoinLeft {
			on,
			alias,
			with,
			input,
			right,
		} => QueryTree::JoinLeft {
			on,
			alias,
			with,
			input: opt(input),
			right: opt(right),
		},
		QueryTree::JoinNatural {
			join_type,
			fragment,
			alias,
			with,
			input,
			right,
		} => QueryTree::JoinNatural {
			join_type,
			fragment,
			alias,
			with,
			input: opt(input),
			right: opt(right),
		},
		QueryTree::Lookup {
			join_type,
			on,
			alias,
			with,
			input,
			right,
		} => QueryTree::Lookup {
			join_type,
			on,
			alias,
			with,
			input: opt(input),
			right: opt(right),
		},
		QueryTree::Union {
			fragment,
			input,
			right,
		} => QueryTree::Union {
			fragment,
			input: opt(input),
			right: opt(right),
		},
		QueryTree::DeleteTable {
			target,
			returning,
			input,
		} => QueryTree::DeleteTable {
			target,
			returning: opt_some(returning),
			input: opt(input),
		},
		QueryTree::DeleteRingBuffer {
			target,
			returning,
			input,
		} => QueryTree::DeleteRingBuffer {
			target,
			returning: opt_some(returning),
			input: opt(input),
		},
		QueryTree::DeleteSeries {
			target,
			returning,
			input,
		} => QueryTree::DeleteSeries {
			target,
			returning: opt_some(returning),
			input: opt(input),
		},
		QueryTree::Update {
			target,
			returning,
			input,
		} => QueryTree::Update {
			target,
			returning: opt_some(returning),
			input: opt(input),
		},
		QueryTree::UpdateRingBuffer {
			target,
			returning,
			input,
		} => QueryTree::UpdateRingBuffer {
			target,
			returning: opt_some(returning),
			input: opt(input),
		},
		QueryTree::UpdateSeries {
			target,
			returning,
			input,
		} => QueryTree::UpdateSeries {
			target,
			returning: opt_some(returning),
			input: opt(input),
		},
		leaf @ (QueryTree::SourceScan {
			..
		}
		| QueryTree::ReturningScan {
			..
		}
		| QueryTree::RemoteScan {
			..
		}
		| QueryTree::InlineData {
			..
		}
		| QueryTree::Generator {
			..
		}
		| QueryTree::VariableSource {
			..
		}
		| QueryTree::Environment {
			..
		}
		| QueryTree::Statement(_)) => leaf,
	}
}

fn is_true(condition: &Expression) -> bool {
	matches!(condition, Expression::Constant(constant @ ConstantExpression::Bool { .. }) if matches!(constant.to_value(), Ok(Value::Bool(true))))
}

#[cfg(test)]
mod tests;
