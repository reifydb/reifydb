// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{error::diagnostic::catalog::table_not_found, interface::catalog::namespace::Namespace};
use reifydb_rql_frontend::bump::{BumpBox, BumpFragment, BumpVec};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	nodes::{EnvironmentNode, InlineDataNode},
	optimize::rules::optimize_tree,
	plan::{
		logical::{
			LogicalPlan,
			tree::{QueryTree, fold},
		},
		physical::{Compiler, PhysicalPlan},
		view_not_writable,
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn bump_box(&self, plan: PhysicalPlan<'bump>) -> BumpBox<'bump, PhysicalPlan<'bump>> {
		BumpBox::new_in(plan, self.bump)
	}

	pub(crate) fn view_or_table_not_found(
		&mut self,
		rx: &mut Transaction<'_>,
		namespace: &Namespace,
		name: &BumpFragment<'bump>,
		operation: &'static str,
	) -> Result<ValueError, ValueError> {
		let fragment = self.interner.intern_fragment(name);
		if let Some(refusal) =
			view_not_writable(&self.catalog, rx, namespace, name.text(), operation, fragment.clone())?
		{
			return Ok(refusal);
		}
		Ok(ValueError(Box::new(table_not_found(fragment, namespace.name(), name.text()))))
	}

	pub fn compile(
		&mut self,
		rx: &mut Transaction<'_>,
		logical: impl IntoIterator<Item = LogicalPlan<'bump>>,
	) -> Result<Option<PhysicalPlan<'bump>>, ValueError> {
		match fold(self.bump, logical)? {
			Some(tree) => {
				let tree = optimize_tree(self.bump, tree);
				Ok(Some(self.compile_tree(rx, tree)?))
			}
			None => Ok(None),
		}
	}

	pub(crate) fn compile_branch(
		&mut self,
		rx: &mut Transaction<'_>,
		statements: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
	) -> Result<Vec<PhysicalPlan<'bump>>, ValueError> {
		let mut branch = Vec::with_capacity(statements.len());
		for statement in statements {
			if let Some(plan) = self.compile(rx, statement)? {
				branch.push(plan);
			}
		}
		Ok(branch)
	}

	pub(crate) fn compile_tree(
		&mut self,
		rx: &mut Transaction<'_>,
		tree: QueryTree<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		match tree {
			QueryTree::Aggregate {
				node: aggregate,
				input,
			} => self.compile_aggregate(rx, aggregate, input),

			QueryTree::Assert {
				node: assert_node,
				input,
			} => self.compile_assert(rx, assert_node, input),

			QueryTree::Filter {
				node: filter,
				input,
			} => self.compile_filter(rx, filter, input),

			QueryTree::Gate {
				node: gate,
				input,
			} => self.compile_gate(rx, gate, input),

			QueryTree::InlineData {
				node: inline,
			} => {
				return Ok(PhysicalPlan::InlineData(InlineDataNode {
					rows: inline.rows,
				}));
			}

			QueryTree::Generator {
				node: generator,
			} => self.compile_generator(generator),

			QueryTree::DeleteTable {
				target,
				returning,
				input,
			} => self.compile_delete_table(rx, target, returning, input),

			QueryTree::DeleteRingBuffer {
				target,
				returning,
				input,
			} => self.compile_delete_ring_buffer(rx, target, returning, input),

			QueryTree::DeleteSeries {
				target,
				returning,
				input,
			} => self.compile_delete_series(rx, target, returning, input),

			QueryTree::Update {
				target,
				returning,
				input,
			} => self.compile_update(rx, target, returning, input),

			QueryTree::UpdateRingBuffer {
				target,
				returning,
				input,
			} => self.compile_update_ring_buffer(rx, target, returning, input),

			QueryTree::UpdateSeries {
				target,
				returning,
				input,
			} => self.compile_update_series(rx, target, returning, input),

			QueryTree::JoinInner {
				on,
				alias,
				with,
				rql,
				input,
				right,
			} => self.compile_join_inner(rx, on, alias, with, rql, input, right),

			QueryTree::JoinLeft {
				on,
				alias,
				with,
				rql,
				input,
				right,
			} => self.compile_join_left(rx, on, alias, with, rql, input, right),

			QueryTree::JoinNatural {
				join_type,
				fragment,
				alias,
				with,
				rql,
				input,
				right,
			} => self.compile_join_natural(rx, join_type, fragment, alias, with, rql, input, right),

			QueryTree::Lookup {
				join_type,
				on,
				alias,
				with,
				input,
				right,
			} => self.compile_lookup(rx, join_type, on, alias, with, input, right),

			QueryTree::Order {
				node: order,
				input,
			} => self.compile_order(rx, order, input),

			QueryTree::Changes {
				node: changes,
				input,
			} => self.compile_changes(rx, changes, input),

			QueryTree::Distinct {
				node: distinct,
				input,
			} => self.compile_distinct(rx, distinct, input),

			QueryTree::Map {
				node: map,
				input,
			} => self.compile_map(rx, map, input),

			QueryTree::Extend {
				node: extend,
				input,
			} => self.compile_extend(rx, extend, input),

			QueryTree::Patch {
				node: patch,
				input,
			} => self.compile_patch(rx, patch, input),

			QueryTree::Apply {
				node: apply,
				input,
			} => self.compile_apply(rx, apply, input),

			QueryTree::SourceScan {
				node: scan,
			} => self.compile_source_scan(scan),

			QueryTree::ReturningScan {
				node: image,
			} => self.compile_returning_scan(image),

			QueryTree::Returning {
				post,
				pre,
			} => self.compile_returning(rx, post, pre),

			QueryTree::RemoteScan {
				node: scan,
			} => self.compile_remote_scan(scan),

			QueryTree::Take {
				node: take,
				input,
			} => self.compile_take(rx, take, input),

			QueryTree::Window {
				node: window,
				input,
			} => self.compile_window(rx, window, input),

			QueryTree::VariableSource {
				node: source,
			} => self.compile_variable_source(source),

			QueryTree::Environment {
				..
			} => {
				return Ok(PhysicalPlan::Environment(EnvironmentNode {}));
			}

			QueryTree::AppendQuery {
				fragment,
				input,
				right,
			} => self.compile_append_query(rx, fragment, input, right),

			QueryTree::Statement(plan) => self.compile_statement(rx, plan),
		}
	}
}
