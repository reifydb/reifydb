// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, shape::RowFamily};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::{
		append::AppendOperator,
		extend::ExtendOperator,
		filter::FilterOperator,
		first_input,
		map::MapOperator,
		sink::{enums::check_enum_columns, table::TableSink},
		sort::SortOperator,
		source::{SourceOperator, expand_enum_groups},
	},
};
use reifydb_model::{
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::catalog::flow::OperatorId,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::error::ValueError;

use crate::{node::Node, txn::Lookup};

pub fn build<T: Lookup>(
	txn: &mut T,
	flow: &FlowDag,
	routines: &Routines,
	runtime_context: &RuntimeContext,
) -> Result<Vec<(OperatorId, Node)>, ValueError> {
	let ctx = Arc::new(FlowContext::default());
	let mut nodes: Vec<(OperatorId, Node)> = Vec::new();
	for operator_id in flow.topological_order() {
		let operator = flow.get_operator(operator_id).unwrap_or_else(|| {
			panic!("transactional flow {:?} orders operator {} it does not hold", flow.id, operator_id)
		});
		let inputs = &operator.inputs;
		let node = match operator.ty.clone() {
			OperatorDef::SourceTable {
				table,
				..
			} => {
				let columns = txn.table(table)?.columns;
				Node::Source(SourceOperator::from_columns(*operator_id, &columns, RowFamily::Table)?)
			}
			OperatorDef::SourceView {
				view,
			} => {
				let view = txn.view(view)?;
				Node::Source(SourceOperator::from_columns(
					*operator_id,
					view.columns(),
					view.storage_kind().row_family(),
				)?)
			}
			OperatorDef::SourceRingBuffer {
				..
			} => unimplemented!(),
			OperatorDef::SourceSeries {
				..
			} => unimplemented!(),
			OperatorDef::Filter {
				conditions,
			} => Node::Filter(FilterOperator::new(
				parent_layout(&nodes, first_input(inputs)?)?,
				*operator_id,
				conditions,
				routines.clone(),
				runtime_context.clone(),
				Arc::clone(&ctx),
			)?),
			OperatorDef::Map {
				expressions,
			} => {
				let parent_layout = parent_layout(&nodes, first_input(inputs)?)?;
				let input_system =
					parent_layout.as_ref().map(RowLayout::system_columns).unwrap_or_default();
				let parent = parent_layout.as_ref().map(RowLayout::user_layout).transpose()?;
				let expressions =
					expand_enum_groups(parent.as_ref(), expressions, |id| txn.sumtype(id))?;
				Node::Map(
					MapOperator::new(
						parent,
						*operator_id,
						expressions,
						routines.clone(),
						runtime_context.clone(),
						Arc::clone(&ctx),
					)?
					.with_input_system(input_system)
					.with_input_layout(parent_layout),
				)
			}
			OperatorDef::Extend {
				expressions,
			} => {
				let parent_layout = parent_layout(&nodes, first_input(inputs)?)?;
				let input_system =
					parent_layout.as_ref().map(RowLayout::system_columns).unwrap_or_default();
				let parent = parent_layout.as_ref().map(RowLayout::user_layout).transpose()?;
				let expressions =
					expand_enum_groups(parent.as_ref(), expressions, |id| txn.sumtype(id))?;
				Node::Extend(
					ExtendOperator::new(
						parent,
						*operator_id,
						expressions,
						routines.clone(),
						runtime_context.clone(),
						Arc::clone(&ctx),
					)?
					.with_input_system(input_system)
					.with_input_layout(parent_layout),
				)
			}
			OperatorDef::Append {} => {
				let mut parent_layouts = Vec::with_capacity(inputs.len());
				for input_node_id in inputs {
					parent_layouts.push(parent_layout(&nodes, *input_node_id)?);
				}
				Node::Append(AppendOperator::from_flow(flow, *operator_id, inputs, parent_layouts)?)
			}
			OperatorDef::Sort {
				by,
			} => Node::Sort(
				SortOperator::new(parent_layout(&nodes, first_input(inputs)?)?, *operator_id)
					.with_keys(by),
			),
			OperatorDef::SinkTableView {
				view,
			} => {
				let parent_layout = parent_layout(&nodes, first_input(inputs)?)?;
				let view = txn.view(view)?;
				let object = format!("{}::{}", txn.namespace(view.namespace())?.name(), view.name());
				check_enum_columns(&object, view.columns(), parent_layout.as_ref(), |id| {
					let sumtype = txn.sumtype(id)?;
					let namespace = txn.namespace(sumtype.namespace)?;
					Ok(format!("{}::{}", namespace.name(), sumtype.name))
				})?;
				let shape = txn.view_shape(&view)?;
				Node::Sink(
					TableSink::new(*operator_id, view, object, shape, runtime_context.clone())
						.with_input_layout(parent_layout),
				)
			}
			OperatorDef::SourceInlineData {
				..
			}
			| OperatorDef::Gate {
				..
			}
			| OperatorDef::Changes {
				..
			}
			| OperatorDef::Join {
				..
			}
			| OperatorDef::Aggregate {
				..
			}
			| OperatorDef::Take {
				..
			}
			| OperatorDef::Distinct {
				..
			}
			| OperatorDef::Apply {
				..
			}
			| OperatorDef::SinkRingBufferView {
				..
			}
			| OperatorDef::SinkSeriesView {
				..
			}
			| OperatorDef::SinkQueueView {
				..
			}
			| OperatorDef::SinkEphemeralSubscription {
				..
			}
			| OperatorDef::Window {
				..
			}
			| OperatorDef::Lookup {
				..
			} => panic!("transactional flow {:?} holds unsupported operator {}", flow.id, operator_id),
		};
		nodes.push((*operator_id, node));
	}
	Ok(nodes)
}

fn require_parent(nodes: &[(OperatorId, Node)], input: OperatorId) -> Result<&Node, ValueError> {
	nodes.iter().find(|(id, _)| *id == input).map(|(_, node)| node).ok_or_else(|| {
		ValueError::from(FlowGraphError::ParentOperatorNotFound {
			input: format!("{:?}", input),
		})
	})
}

fn parent_layout(nodes: &[(OperatorId, Node)], input: OperatorId) -> Result<Option<RowLayout>, ValueError> {
	require_parent(nodes, input)?.output_layout()
}

#[cfg(test)]
mod tests;
