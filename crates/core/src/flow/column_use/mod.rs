// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_rql_expression::Expression;

use crate::{
	flow::{
		dag::FlowDag,
		operator::{LookupObject, OperatorDef},
	},
	interface::catalog::{
		flow::OperatorId,
		id::object::{TableId, ViewId},
	},
	sort::SortKey,
};

const JOIN_ALIAS_DEFAULT: &str = "other";

#[derive(Clone)]
struct CarriedName {
	text: String,
	joined: bool,
}

impl CarriedName {
	fn stored(column: &str) -> Self {
		Self {
			text: column.to_string(),
			joined: false,
		}
	}

	fn joined(alias: &Option<String>, column: &str) -> Self {
		Self {
			text: format!("{}_{column}", alias.as_deref().unwrap_or(JOIN_ALIAS_DEFAULT)),
			joined: true,
		}
	}

	fn is_written_as(&self, text: &str) -> bool {
		match text.strip_prefix(self.text.as_str()) {
			Some("") => true,
			Some(rest) => self.joined && is_duplicate_suffix(rest),
			None => false,
		}
	}
}

enum Step {
	Used,
	Carried(Vec<CarriedName>),
	Replaced,
}

impl FlowDag {
	pub fn uses_table_column(
		&self,
		table: TableId,
		column: &str,
		view_has_column: impl Fn(ViewId, &str) -> bool,
	) -> bool {
		let mut carried: HashMap<OperatorId, Vec<CarriedName>> = HashMap::new();
		for id in self.topological_order() {
			let Some(operator) = self.get_operator(id) else {
				continue;
			};
			let mut names: Vec<CarriedName> = operator
				.inputs
				.iter()
				.filter_map(|input| carried.get(input))
				.flatten()
				.cloned()
				.collect();
			names.extend(read_names(&operator.ty, table, column));
			if names.is_empty() {
				continue;
			}
			match step(&operator.ty, names, &view_has_column) {
				Step::Used => return true,
				Step::Carried(names) => {
					carried.insert(*id, names);
				}
				Step::Replaced => {}
			}
		}
		false
	}
}

fn read_names(operator: &OperatorDef, table: TableId, column: &str) -> Option<CarriedName> {
	match operator {
		OperatorDef::SourceTable {
			table: read,
			..
		} if *read == table => Some(CarriedName::stored(column)),
		OperatorDef::Lookup {
			right: LookupObject::Table(read),
			alias,
			..
		} if *read == table => Some(CarriedName::joined(alias, column)),
		_ => None,
	}
}

fn step(operator: &OperatorDef, names: Vec<CarriedName>, view_has_column: &impl Fn(ViewId, &str) -> bool) -> Step {
	match operator {
		OperatorDef::SourceInlineData {}
		| OperatorDef::SourceTable {
			..
		}
		| OperatorDef::SourceView {
			..
		}
		| OperatorDef::SourceRingBuffer {
			..
		}
		| OperatorDef::SourceSeries {
			..
		}
		| OperatorDef::Append {}
		| OperatorDef::Take {
			..
		} => Step::Carried(names),
		OperatorDef::Filter {
			conditions,
		}
		| OperatorDef::Gate {
			conditions,
		} => used_or_carried(mentions(conditions, &names), names),
		OperatorDef::Extend {
			expressions,
		} => used_or_carried(mentions(expressions, &names), names),
		OperatorDef::Sort {
			by,
		} => used_or_carried(sorts_by(by, &names), names),
		OperatorDef::Changes {
			with,
		} => used_or_carried(with.update_on.iter().any(|column| is_one_of(column, &names)), names),
		OperatorDef::Distinct {
			expressions,
			..
		} => used_or_carried(expressions.is_empty() || mentions(expressions, &names), names),
		OperatorDef::Join {
			left,
			right,
			alias,
			natural,
			with,
			..
		} => {
			let picked = with.pick.as_ref().is_some_and(|pick| sorts_by(&pick.keys, &names));
			let used = *natural || picked || mentions(left, &names) || mentions(right, &names);
			used_or_carried(used, with_joined_names(alias, names))
		}
		OperatorDef::Lookup {
			left,
			..
		} => used_or_carried(mentions(left, &names), names),
		OperatorDef::Map {
			expressions,
		} => used_or_replaced(mentions(expressions, &names)),
		OperatorDef::Aggregate {
			by,
			map,
			..
		} => used_or_replaced(mentions(by, &names) || mentions(map, &names)),
		OperatorDef::Window {
			group_by,
			aggregations,
			..
		} => used_or_replaced(mentions(group_by, &names) || mentions(aggregations, &names)),
		OperatorDef::SinkTableView {
			view,
		}
		| OperatorDef::SinkRingBufferView {
			view,
			..
		}
		| OperatorDef::SinkSeriesView {
			view,
			..
		}
		| OperatorDef::SinkQueueView {
			view,
		} => used_or_replaced(names.iter().any(|name| view_has_column(*view, &name.text))),
		OperatorDef::Apply {
			..
		}
		| OperatorDef::SinkEphemeralSubscription {
			..
		} => Step::Used,
	}
}

fn used_or_carried(used: bool, names: Vec<CarriedName>) -> Step {
	if used {
		return Step::Used;
	}
	Step::Carried(names)
}

fn used_or_replaced(used: bool) -> Step {
	if used {
		return Step::Used;
	}
	Step::Replaced
}

fn with_joined_names(alias: &Option<String>, mut names: Vec<CarriedName>) -> Vec<CarriedName> {
	let joined: Vec<CarriedName> = names.iter().map(|name| CarriedName::joined(alias, &name.text)).collect();
	names.extend(joined);
	names
}

fn mentions(expressions: &[Expression], names: &[CarriedName]) -> bool {
	expressions.iter().any(|expression| {
		expression.exists(|node| match node {
			Expression::Column(column) => is_one_of(column.0.name.text(), names),
			Expression::AccessSource(access) => is_one_of(access.column.name.text(), names),
			_ => false,
		})
	})
}

fn sorts_by(keys: &[SortKey], names: &[CarriedName]) -> bool {
	keys.iter().any(|key| is_one_of(key.column.text(), names))
}

fn is_one_of(text: &str, names: &[CarriedName]) -> bool {
	names.iter().any(|name| name.is_written_as(text))
}

fn is_duplicate_suffix(rest: &str) -> bool {
	rest.strip_prefix('_').is_some_and(|count| count.parse::<usize>().is_ok())
}
