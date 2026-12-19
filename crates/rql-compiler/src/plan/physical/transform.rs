// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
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
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::plan::{
	logical,
	logical::tree::QueryTree,
	physical::{
		ApplyNode, ChangesNode, Compiler, DistinctNode, ExtendNode, MapNode, PatchNode, PhysicalPlan, SortNode,
		TakeNode, WindowNode, try_remote_push_down, try_remote_push_down_with_vars,
	},
};

impl Compiler {
	#[inline(never)]
	pub(crate) fn compile_order<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		order: logical::OrderNode,
		input: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		if let Some(pushed) = try_remote_push_down(&input, || Some(order.rql.clone())) {
			return Ok(pushed);
		}

		return Ok(PhysicalPlan::Sort(SortNode {
			by: order.by,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_changes<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		changes: logical::ChangesNode,
		input: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;
		return Ok(PhysicalPlan::Changes(ChangesNode {
			with: changes.with,
			fragment: changes.fragment,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_distinct<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		distinct: logical::DistinctNode<'bump>,
		input: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		if let Some(pushed) = try_remote_push_down(&input, || Some(distinct.rql.clone())) {
			return Ok(pushed);
		}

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
				id: TableId(1),
				namespace: NamespaceId::SYSTEM,
				name: "_context".to_string(),
				columns: vec![],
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
				index: ColumnIndex(0),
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
	pub(crate) fn compile_map<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		map: logical::MapNode,
		input: Option<Box<QueryTree<'bump>>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		if let Some(ref boxed_input) = input {
			let mut vars = Vec::new();
			for expr in &map.map {
				vars.extend(extract_variable_names(expr));
			}
			if let Some(pushed) =
				try_remote_push_down_with_vars(boxed_input, || Some(map.rql.clone()), vars)
			{
				return Ok(pushed);
			}
		}

		return Ok(PhysicalPlan::Map(MapNode {
			map: map.map,
			input,
			forward: Vec::new(),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_extend<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		extend: logical::ExtendNode,
		input: Option<Box<QueryTree<'bump>>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		if let Some(ref boxed_input) = input {
			let mut vars = Vec::new();
			for expr in &extend.extend {
				vars.extend(extract_variable_names(expr));
			}
			if let Some(pushed) =
				try_remote_push_down_with_vars(boxed_input, || Some(extend.rql.clone()), vars)
			{
				return Ok(pushed);
			}
		}

		return Ok(PhysicalPlan::Extend(ExtendNode {
			extend: extend.extend,
			input,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_patch<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		patch: logical::PatchNode,
		input: Option<Box<QueryTree<'bump>>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		if let Some(ref boxed_input) = input {
			let mut vars = Vec::new();
			for expr in &patch.assignments {
				vars.extend(extract_variable_names(expr));
			}
			if let Some(pushed) =
				try_remote_push_down_with_vars(boxed_input, || Some(patch.rql.clone()), vars)
			{
				return Ok(pushed);
			}
		}

		return Ok(PhysicalPlan::Patch(PatchNode {
			assignments: patch.assignments,
			input,
			forward: Vec::new(),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_apply<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		apply: logical::ApplyNode,
		input: Option<Box<QueryTree<'bump>>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		if let Some(ref boxed_input) = input {
			let mut vars = Vec::new();
			for expr in &apply.params {
				vars.extend(extract_variable_names(expr));
			}
			if let Some(pushed) =
				try_remote_push_down_with_vars(boxed_input, || Some(apply.rql.clone()), vars)
			{
				return Ok(pushed);
			}
		}

		return Ok(PhysicalPlan::Apply(ApplyNode {
			operator: apply.operator.to_owned(),
			params: apply.params,
			with: apply.with,
			input,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_take<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		take: logical::TakeNode,
		input: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		if let Some(pushed) = try_remote_push_down(&input, || Some(format!("TAKE {}", take.take))) {
			return Ok(pushed);
		}

		return Ok(PhysicalPlan::Take(TakeNode {
			take: take.take,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_window<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		window: logical::query::window::WindowNode,
		input: Option<Box<QueryTree<'bump>>>,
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
