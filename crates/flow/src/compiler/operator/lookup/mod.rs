// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::JoinType,
	error::diagnostic::operation::{lookup_right_unsupported, lookup_using_not_partition},
	flow::operator::{LookupObject, OperatorDef},
	interface::catalog::{flow::OperatorId, partition::PartitionColumn, view::View},
	operator_with::{Emit, LookupWith},
};
use reifydb_rql_expression::{Expression, identifier::ColumnObject};
use reifydb_rql_plan::{nodes::LookupNode, query::QueryPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment};

use crate::compiler::{CompileOperator, FlowCompiler, operator::join::extract_join_keys};

pub(crate) struct LookupCompiler {
	pub join_type: JoinType,
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: LookupWith,
}

impl From<LookupNode> for LookupCompiler {
	fn from(node: LookupNode) -> Self {
		Self {
			join_type: node.join_type,
			left: node.left,
			right: node.right,
			on: node.on,
			alias: node.alias,
			with: node.with,
		}
	}
}

struct LookupRight {
	object: LookupObject,
	name: String,
	fragment: Fragment,
	partition_by: Vec<PartitionColumn>,
}

fn lookup_right(plan: &QueryPlan, fallback: &Fragment) -> Result<LookupRight, ValueError> {
	match plan {
		QueryPlan::TableScan(node) => Ok(LookupRight {
			object: LookupObject::Table(node.source.def().id),
			name: node.source.def().name.clone(),
			fragment: node.source.identifier().clone(),
			partition_by: node.source.def().partition_by.clone(),
		}),
		QueryPlan::ViewScan(node) => match node.source.def() {
			View::Table(view) if view.sort.is_empty() => Ok(LookupRight {
				object: LookupObject::View(view.id),
				name: view.name.clone(),
				fragment: node.source.identifier().clone(),
				partition_by: view.partition_by.clone(),
			}),
			_ => Err(error!(lookup_right_unsupported(
				node.source.identifier().clone(),
				&node.source.fully_qualified_name()
			))),
		},
		QueryPlan::RingBufferScan(node) => Ok(LookupRight {
			object: LookupObject::RingBuffer(node.source.def().id),
			name: node.source.def().name.clone(),
			fragment: node.source.identifier().clone(),
			partition_by: node.source.def().partition_by.clone(),
		}),
		QueryPlan::SeriesScan(node) => Err(error!(lookup_right_unsupported(
			node.source.identifier().clone(),
			&node.source.fully_qualified_name()
		))),
		QueryPlan::RemoteScan(node) => {
			Err(error!(lookup_right_unsupported(fallback.clone(), &node.remote_name)))
		}
		other => Err(error!(lookup_right_unsupported(fallback.clone(), other.name()))),
	}
}

fn right_key_name(key: &Expression, alias: &str) -> Option<String> {
	let Expression::AccessSource(access) = key else {
		return None;
	};
	match &access.column.object {
		ColumnObject::Alias(object) if object.text() == alias => Some(access.column.name.text().to_string()),
		_ => None,
	}
}

fn order_left_keys(
	left_keys: Vec<Expression>,
	right_keys: &[Expression],
	alias: &str,
	right: &LookupRight,
) -> Result<Vec<Expression>, ValueError> {
	let not_partition = |fragment: Fragment| error!(lookup_using_not_partition(fragment, &right.name));

	let mut names = Vec::with_capacity(right_keys.len());
	for key in right_keys {
		match right_key_name(key, alias) {
			Some(name) => names.push(name),
			None => return Err(not_partition(key.full_fragment_owned())),
		}
	}

	if names.len() != right.partition_by.len() {
		return Err(not_partition(right.fragment.clone()));
	}

	let mut slots: Vec<Option<Expression>> = vec![None; right.partition_by.len()];
	for (name, (left_key, right_key)) in names.iter().zip(left_keys.into_iter().zip(right_keys)) {
		let Some(index) = right.partition_by.iter().position(|column| column.name == *name) else {
			return Err(not_partition(right_key.full_fragment_owned()));
		};
		if slots[index].is_some() {
			return Err(not_partition(right_key.full_fragment_owned()));
		}
		slots[index] = Some(left_key);
	}

	Ok(slots.into_iter().flatten().collect())
}

impl CompileOperator for LookupCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let alias_fragment = self.alias.clone().unwrap_or(Fragment::None);
		let right = lookup_right(&self.right, &alias_fragment)?;
		let alias = self.alias.as_ref().map(|f| f.text().to_string()).unwrap_or_else(|| right.name.clone());

		let (left_keys, right_keys) = extract_join_keys(&self.on);
		let left = order_left_keys(left_keys, &right_keys, &alias, &right)?;

		let left_node = compiler.compile_plan(txn, *self.left)?;
		let right_node = match self.with.emit {
			Emit::On | Emit::After(_) => Some(compiler.compile_plan(txn, *self.right)?),
			Emit::Off => None,
		};

		let node_id = compiler.add_node(
			txn,
			OperatorDef::Lookup {
				join_type: self.join_type,
				right: right.object,
				left,
				alias: Some(alias),
				with: self.with.clone(),
			},
		)?;

		compiler.add_edge(txn, &left_node, &node_id)?;
		if let Some(right_node) = right_node {
			compiler.add_edge(txn, &right_node, &node_id)?;
		}

		Ok(node_id)
	}
}

#[cfg(test)]
mod tests;
