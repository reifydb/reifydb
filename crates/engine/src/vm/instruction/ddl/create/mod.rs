// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod flow;
pub(crate) mod group_plan;
pub(crate) mod requirements;

use std::iter::once;

use reifydb_catalog::{
	catalog::view::ViewColumnToCreate,
	error::kind::CatalogObjectKind,
	store::{definition::column_index, view::create::ViewStorage},
};
use reifydb_model::{interface::catalog::view::ViewSortKey, sort::SortKey};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{nodes::create::CompiledViewStorageKind, query::QueryPlan};
use reifydb_value::{error::ValueError, fragment::Fragment};

fn outermost_sort(plan: &QueryPlan) -> Option<&Vec<SortKey>> {
	let mut current = plan;
	loop {
		current = match current {
			QueryPlan::Sort(node) => return Some(&node.by),
			QueryPlan::Map(node) => node.input.as_deref()?,
			QueryPlan::Extend(node) => node.input.as_deref()?,
			QueryPlan::Filter(node) => &node.input,
			QueryPlan::Take(node) => &node.input,
			QueryPlan::Distinct(node) => &node.input,
			_ => return None,
		};
	}
}

pub(crate) fn view_storage(kind: &CompiledViewStorageKind) -> ViewStorage {
	match kind {
		CompiledViewStorageKind::Table {
			partition_by,
		} => ViewStorage::Table {
			partition_by: partition_by.clone(),
		},
		CompiledViewStorageKind::RingBuffer {
			capacity,
			partition_by,
		} => ViewStorage::RingBuffer {
			capacity: *capacity,
			partition_by: partition_by.clone(),
		},
		CompiledViewStorageKind::Series {
			key,
			partition_by,
		} => ViewStorage::Series {
			key: key.clone(),
			tag: None,
			partition_by: partition_by.clone(),
		},
		CompiledViewStorageKind::Queue {
			..
		} => unreachable!("a queue view creates its queue before its view storage"),
	}
}

pub(crate) fn extract_view_sort(
	as_clause: &QueryPlan,
	view: &Fragment,
	columns: &[ViewColumnToCreate],
) -> Result<Vec<ViewSortKey>, ValueError> {
	let Some(by) = outermost_sort(as_clause) else {
		return Ok(Vec::new());
	};
	resolve_sort_keys(by, view, columns)
}

fn resolve_sort_keys(
	by: &[SortKey],
	view: &Fragment,
	columns: &[ViewColumnToCreate],
) -> Result<Vec<ViewSortKey>, ValueError> {
	let mut resolved = Vec::with_capacity(by.len());
	for key in by {
		let Some(index) = columns.iter().position(|c| c.name.text() == key.column.text()) else {
			return Ok(Vec::new());
		};
		resolved.push(ViewSortKey {
			column: column_index(CatalogObjectKind::View, view, index)?,
			direction: key.direction.clone(),
		});
	}
	Ok(resolved)
}

pub mod authentication;
pub mod authentication_method;
pub mod binding;
pub mod deferred;
pub mod dictionary;
pub mod durable_subscription;
pub mod event;

pub mod identity;
pub mod identity_attribute;
pub mod migration;
pub mod namespace;
pub mod policy;
pub mod primary_key;
pub mod procedure;
pub mod property;
pub mod queue;
pub mod relationship;
pub mod remote_namespace;
pub mod ringbuffer;
pub mod role;
pub mod series;
pub mod sink;
pub mod source;
pub mod sumtype;
pub mod table;
pub mod test;
pub mod transactional;
pub mod windowed_view_group;

fn plan_expressions_and_inputs(plan: &mut QueryPlan) -> (Vec<&mut Expression>, Vec<&mut QueryPlan>) {
	match plan {
		QueryPlan::Filter(node) => (node.conditions.iter_mut().collect(), vec![&mut node.input]),
		QueryPlan::RowPointLookup(node) => (Vec::new(), vec![&mut node.fallback]),
		QueryPlan::RowRangeScan(node) => (Vec::new(), vec![&mut node.fallback]),
		QueryPlan::PendingAccess(_) => {
			panic!("a pending access path reached a create statement before the copy step chose it")
		}
		QueryPlan::PartitionParameterScan(node) => (Vec::new(), vec![&mut node.scan]),
		QueryPlan::SeriesParameterScan(node) => (Vec::new(), vec![&mut node.scan]),
		QueryPlan::Gate(node) => (node.conditions.iter_mut().collect(), vec![&mut node.input]),
		QueryPlan::Changes(node) => (Vec::new(), vec![&mut node.input]),
		QueryPlan::Map(node) => {
			(node.map.iter_mut().collect(), node.input.as_deref_mut().into_iter().collect())
		}
		QueryPlan::Extend(node) => {
			(node.extend.iter_mut().collect(), node.input.as_deref_mut().into_iter().collect())
		}
		QueryPlan::Patch(node) => {
			(node.assignments.iter_mut().collect(), node.input.as_deref_mut().into_iter().collect())
		}
		QueryPlan::Apply(node) => {
			(node.params.iter_mut().collect(), node.input.as_deref_mut().into_iter().collect())
		}
		QueryPlan::Assert(node) => {
			(node.conditions.iter_mut().collect(), node.input.as_deref_mut().into_iter().collect())
		}
		QueryPlan::Aggregate(node) => {
			(node.by.iter_mut().chain(&mut node.map).collect(), vec![&mut node.input])
		}
		QueryPlan::Window(node) => (
			node.group_by.iter_mut().chain(&mut node.aggregations).collect(),
			node.input.as_deref_mut().into_iter().collect(),
		),
		QueryPlan::JoinInner(node) => (node.on.iter_mut().collect(), vec![&mut node.left, &mut node.right]),
		QueryPlan::JoinLeft(node) => (node.on.iter_mut().collect(), vec![&mut node.left, &mut node.right]),
		QueryPlan::JoinNatural(node) => (Vec::new(), vec![&mut node.left, &mut node.right]),
		QueryPlan::Lookup(node) => (node.on.iter_mut().collect(), vec![&mut node.left, &mut node.right]),
		QueryPlan::Append(node) => (Vec::new(), vec![&mut node.left, &mut node.right]),
		QueryPlan::Returning(node) => {
			(Vec::new(), once(&mut *node.post).chain(node.pre.as_deref_mut()).collect())
		}
		QueryPlan::Distinct(node) => (Vec::new(), vec![&mut node.input]),
		QueryPlan::Sort(node) => (Vec::new(), vec![&mut node.input]),
		QueryPlan::Take(node) => (Vec::new(), vec![&mut node.input]),
		QueryPlan::InlineData(node) => (
			node.rows.rows_mut().iter_mut().flatten().map(|field| field.expression.as_mut()).collect(),
			Vec::new(),
		),
		QueryPlan::Generator(node) => (node.expressions.iter_mut().collect(), Vec::new()),
		QueryPlan::CallFunction(node) => (node.arguments.iter_mut().collect(), Vec::new()),
		QueryPlan::RemoteScan(_)
		| QueryPlan::TableScan(_)
		| QueryPlan::TableVirtualScan(_)
		| QueryPlan::ViewScan(_)
		| QueryPlan::RingBufferScan(_)
		| QueryPlan::DictionaryScan(_)
		| QueryPlan::SeriesScan(_)
		| QueryPlan::QueueScan(_)
		| QueryPlan::IndexScan(_)
		| QueryPlan::Variable(_)
		| QueryPlan::ReturningScan(_)
		| QueryPlan::Environment(_)
		| QueryPlan::RunTests(_)
		| QueryPlan::SharedInput
		| QueryPlan::SharedWindow => (Vec::new(), Vec::new()),
	}
}

pub(crate) fn count_windowed_nodes(plan: &mut QueryPlan) -> usize {
	let mut nodes = WindowedNodes {
		count: 0,
	};
	nodes.visit(plan);
	nodes.count
}

struct WindowedNodes {
	count: usize,
}

impl WindowedNodes {
	fn visit(&mut self, plan: &mut QueryPlan) {
		self.count_node(plan);
		let (_, inputs) = plan_expressions_and_inputs(plan);
		for input in inputs {
			self.visit(input);
		}
	}

	fn count_node(&mut self, plan: &QueryPlan) {
		if is_windowed_node(plan) {
			self.count += 1;
		}
	}
}

pub(crate) fn split_at_windowed_node(plan: &mut QueryPlan) -> Option<Option<QueryPlan>> {
	if is_windowed_node(plan) {
		return take_windowed_input(plan);
	}
	let (_, mut inputs) = plan_expressions_and_inputs(plan);
	if inputs.len() != 1 {
		return None;
	}
	let input = inputs.pop()?;
	split_at_windowed_node(input)
}

fn take_windowed_input(plan: &mut QueryPlan) -> Option<Option<QueryPlan>> {
	let input = match plan {
		QueryPlan::Apply(node) => &mut node.input,
		QueryPlan::Window(node) => &mut node.input,
		_ => return None,
	};
	Some(input.replace(Box::new(QueryPlan::SharedInput)).map(|prefix| *prefix))
}

fn is_windowed_node(plan: &QueryPlan) -> bool {
	match plan {
		QueryPlan::Apply(node) => node.with.windows.is_windowed(),
		QueryPlan::Window(_) => true,
		_ => false,
	}
}

#[cfg(test)]
mod tests;
