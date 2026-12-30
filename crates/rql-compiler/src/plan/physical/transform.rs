// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{
	common::TimeSource,
	interface::{
		catalog::{
			column::Column,
			id::{
				column::ColumnId,
				object::{NamespaceId, TableId},
			},
			namespace::Namespace,
			table::Table,
		},
		resolved::{ResolvedNamespace, column::ResolvedColumn, object::ResolvedObject, table::ResolvedTable},
	},
};
use reifydb_rql_expression::variables::extract_variable_names;
use reifydb_rql_plan::{
	logical,
	nodes::TakeLimit,
	physical::{
		ApplyNode, ChangesNode, DistinctNode, ExtendNode, MapNode, PatchNode, PhysicalPlan, SortNode, TakeNode,
		WindowNode,
	},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::plan::{
	logical::{
		query::{
			apply::apply_ast, distinct::distinct_ast, extend::extend_ast, map::map_ast, order::order_ast,
			patch::patch_ast, take::take_ast,
		},
		tree::QueryTree,
	},
	physical::{
		Compiler,
		remote::{PushDown, try_remote_push_down},
	},
};

impl Compiler {
	#[inline(never)]
	pub(crate) fn compile_order(
		&mut self,
		rx: &mut Transaction<'_>,
		order: logical::OrderNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		let input = match try_remote_push_down(input, || order_ast(&order), Vec::new())? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		return Ok(PhysicalPlan::Sort(SortNode {
			by: order.by,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_changes(
		&mut self,
		rx: &mut Transaction<'_>,
		changes: logical::ChangesNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;
		return Ok(PhysicalPlan::Changes(ChangesNode {
			with: changes.with,
			fragment: changes.fragment,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_distinct(
		&mut self,
		rx: &mut Transaction<'_>,
		distinct: logical::DistinctNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		let input = match try_remote_push_down(input, || distinct_ast(&distinct), Vec::new())? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		let mut resolved_columns = Vec::with_capacity(distinct.columns.len());
		for col in distinct.columns {
			let namespace = ResolvedNamespace::new(
				Fragment::internal("_context"),
				Namespace::Local {
					id: NamespaceId::SYSTEM,
					name: "_context".to_string(),
					local_name: "_context".to_string(),
					parent_id: NamespaceId::ROOT,
				},
			);

			let table_def = Table {
				id: TableId::persistent(1),
				namespace: NamespaceId::SYSTEM,
				name: "_context".to_string(),
				columns: vec![],
				row_shape: RowShapeId(0),
				primary_key: None,
				partition_by: vec![],
				time: TimeSource::Processing,
			};

			let resolved_table = ResolvedTable::new(Fragment::internal("_context"), namespace, table_def);

			let resolved_source = ResolvedObject::Table(resolved_table);

			let column_def = Column {
				id: ColumnId(1),
				name: col.name.text().to_string(),
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			};

			resolved_columns.push(ResolvedColumn::new(col.name.to_owned(), resolved_source, column_def));
		}

		return Ok(PhysicalPlan::Distinct(DistinctNode {
			columns: resolved_columns,
			with: distinct.with,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_map(
		&mut self,
		rx: &mut Transaction<'_>,
		map: logical::MapNode,
		input: Option<Box<QueryTree>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		let input = match input {
			Some(boxed_input) => {
				let mut vars = Vec::new();
				for expr in &map.map {
					vars.extend(extract_variable_names(expr));
				}
				match try_remote_push_down(*boxed_input, || map_ast(&map), vars)? {
					PushDown::Pushed(pushed) => return Ok(pushed),
					PushDown::Local(input) => Some(Box::new(input)),
				}
			}
			None => None,
		};

		return Ok(PhysicalPlan::Map(MapNode {
			map: map.map,
			input,
			forward: Vec::new(),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_extend(
		&mut self,
		rx: &mut Transaction<'_>,
		extend: logical::ExtendNode,
		input: Option<Box<QueryTree>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		let input = match input {
			Some(boxed_input) => {
				let mut vars = Vec::new();
				for expr in &extend.extend {
					vars.extend(extract_variable_names(expr));
				}
				match try_remote_push_down(*boxed_input, || extend_ast(&extend), vars)? {
					PushDown::Pushed(pushed) => return Ok(pushed),
					PushDown::Local(input) => Some(Box::new(input)),
				}
			}
			None => None,
		};

		return Ok(PhysicalPlan::Extend(ExtendNode {
			extend: extend.extend,
			input,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_patch(
		&mut self,
		rx: &mut Transaction<'_>,
		patch: logical::PatchNode,
		input: Option<Box<QueryTree>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		let input = match input {
			Some(boxed_input) => {
				let mut vars = Vec::new();
				for expr in &patch.assignments {
					vars.extend(extract_variable_names(expr));
				}
				match try_remote_push_down(*boxed_input, || patch_ast(&patch), vars)? {
					PushDown::Pushed(pushed) => return Ok(pushed),
					PushDown::Local(input) => Some(Box::new(input)),
				}
			}
			None => None,
		};

		return Ok(PhysicalPlan::Patch(PatchNode {
			assignments: patch.assignments,
			input,
			forward: Vec::new(),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_apply(
		&mut self,
		rx: &mut Transaction<'_>,
		apply: logical::ApplyNode,
		input: Option<Box<QueryTree>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		let input = match input {
			Some(boxed_input) => {
				let mut vars = Vec::new();
				for expr in &apply.params {
					vars.extend(extract_variable_names(expr));
				}
				match try_remote_push_down(*boxed_input, || apply_ast(&apply), vars)? {
					PushDown::Pushed(pushed) => return Ok(pushed),
					PushDown::Local(input) => Some(Box::new(input)),
				}
			}
			None => None,
		};

		return Ok(PhysicalPlan::Apply(ApplyNode {
			operator: apply.operator.to_owned(),
			params: apply.params,
			with: apply.with,
			input,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_take(
		&mut self,
		rx: &mut Transaction<'_>,
		take: logical::TakeNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		let vars = match &take.take {
			TakeLimit::Variable(name) => vec![name.clone()],
			TakeLimit::Literal(_) => Vec::new(),
		};
		let input = match try_remote_push_down(input, || take_ast(&take), vars)? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		return Ok(PhysicalPlan::Take(TakeNode {
			take: take.take,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_window(
		&mut self,
		rx: &mut Transaction<'_>,
		window: logical::WindowNode,
		input: Option<Box<QueryTree>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));
		return Ok(PhysicalPlan::Window(WindowNode {
			group_by: window.group_by,
			aggregations: window.aggregations,
			with: window.with,
			fragment: window.fragment,
			input,
		}));
	}
}
