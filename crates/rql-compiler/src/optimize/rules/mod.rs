// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::resolved::object::ResolvedObject;
use reifydb_rql_expression::{
	Expression,
	constant::ConstantExpression,
	name::{column_refs, display_label},
};
use reifydb_value::value::{Value, system_columns::SystemColumn};

use crate::plan::logical::{ExtendNode, FilterNode, MapNode, tree::QueryTree};

type Input<'bump> = Box<QueryTree<'bump>>;

pub(crate) fn optimize_tree<'bump>(tree: QueryTree<'bump>) -> QueryTree<'bump> {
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

fn push_filter<'bump>(filter: FilterNode, input: Input<'bump>) -> QueryTree<'bump> {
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
		} if passes_map(&filter, &node, &inner) => QueryTree::Map {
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

fn passes_map<'bump>(filter: &FilterNode, map: &MapNode, input: &QueryTree<'bump>) -> bool {
	column_refs(&filter.condition).iter().all(|r| {
		let name = r.name.text();
		(is_system_column(name) && user_column_below(input, name) == Some(false))
			|| map.map.iter().any(|e| matches!(e, Expression::Column(c) if c.0.name.text() == name))
	})
}

fn passes_extend(filter: &FilterNode, extend: &ExtendNode) -> bool {
	let written: Vec<_> = extend.extend.iter().map(display_label).collect();
	column_refs(&filter.condition).iter().all(|r| written.iter().all(|w| w.text() != r.name.text()))
}

fn opt<'bump>(input: Input<'bump>) -> Input<'bump> {
	Box::new(optimize_tree(*input))
}

fn opt_some<'bump>(input: Option<Input<'bump>>) -> Option<Input<'bump>> {
	input.map(|input| opt(input))
}

fn map_inputs<'bump>(tree: QueryTree<'bump>) -> QueryTree<'bump> {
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
			rql,
			input,
			right,
		} => QueryTree::JoinInner {
			on,
			alias,
			with,
			rql,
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
			rql,
			input,
			right,
		} => QueryTree::JoinLeft {
			on,
			alias,
			with,
			rql,
			input: opt(input),
			right: opt(right),
		},
		QueryTree::JoinNatural {
			join_type,
			fragment,
			alias,
			with,
			rql,
			input,
			right,
		} => QueryTree::JoinNatural {
			join_type,
			fragment,
			alias,
			with,
			rql,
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
		QueryTree::AppendQuery {
			fragment,
			input,
			right,
		} => QueryTree::AppendQuery {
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

fn user_column_below(tree: &QueryTree<'_>, name: &str) -> Option<bool> {
	match tree {
		QueryTree::SourceScan {
			node,
		} => match &node.source {
			ResolvedObject::Dictionary(_) => None,
			source => Some(source.find_column(name).is_some()),
		},
		QueryTree::Filter {
			input,
			..
		}
		| QueryTree::Order {
			input,
			..
		}
		| QueryTree::Take {
			input,
			..
		}
		| QueryTree::Distinct {
			input,
			..
		}
		| QueryTree::Gate {
			input,
			..
		}
		| QueryTree::Patch {
			input: Some(input),
			..
		} => user_column_below(input, name),
		QueryTree::Extend {
			node,
			input,
		} => {
			if node.extend.iter().any(|e| display_label(e).text() == name) {
				return Some(true);
			}
			match input {
				Some(input) => user_column_below(input, name),
				None => Some(false),
			}
		}
		QueryTree::Map {
			node,
			..
		} => Some(node.map.iter().any(|e| display_label(e).text() == name)),
		_ => None,
	}
}

fn is_true(condition: &Expression) -> bool {
	matches!(condition, Expression::Constant(constant @ ConstantExpression::Bool { .. }) if matches!(constant.to_value(), Ok(Value::Bool(true))))
}

fn is_system_column(name: &str) -> bool {
	let bare = name.strip_prefix('#').unwrap_or(name);
	SystemColumn::ALL.iter().any(|c| &c.name()[1..] == bare)
}

#[cfg(test)]
mod tests;
