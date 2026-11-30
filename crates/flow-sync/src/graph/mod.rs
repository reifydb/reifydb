// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::SchemaRef;
use reifydb_core::{
	flow::{
		dag::FlowDag,
		operator::{
			OperatorDef,
			OperatorDef::{
				Aggregate, Append, Apply, Changes, Distinct, Extend, Filter, Gate, Join, Map,
				SinkQueueView, SinkRingBufferView, SinkSeriesView, SinkSubscription, SinkTableView,
				Sort, SourceInlineData, SourceRingBuffer, SourceSeries, SourceTable, SourceView, Take,
				Window,
			},
		},
	},
	interface::catalog::flow::OperatorId,
};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::{
		append::AppendOperator,
		extend::ExtendOperator,
		filter::FilterOperator,
		first_input,
		map::MapOperator,
		sink::table::TableSink,
		sort::SortOperator,
		source::{SourceOperator, expand_enum_groups, sumtype_tags},
	},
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
			SourceTable {
				table,
				..
			} => {
				let columns = txn.table(table)?.columns;
				let tags = sumtype_tags(&columns);
				Node::Source(SourceOperator::from_columns(*operator_id, &columns, tags)?)
			}
			SourceView {
				view,
			} => {
				let view = txn.view(view)?;
				let tags = sumtype_tags(view.columns());
				Node::Source(SourceOperator::from_columns(*operator_id, view.columns(), tags)?)
			}
			SourceRingBuffer {
				..
			} => unimplemented!(),
			SourceSeries {
				..
			} => unimplemented!(),
			Filter {
				conditions,
			} => Node::Filter(FilterOperator::new(
				parent_schema(&nodes, first_input(inputs)?)?,
				*operator_id,
				conditions,
				routines.clone(),
				runtime_context.clone(),
				Arc::clone(&ctx),
			)?),
			Map {
				expressions,
			} => {
				let parent = parent_schema(&nodes, first_input(inputs)?)?;
				let expressions =
					expand_enum_groups(parent.as_ref(), expressions, |id| txn.sumtype(id))?;
				Node::Map(MapOperator::new(
					parent,
					*operator_id,
					expressions,
					routines.clone(),
					runtime_context.clone(),
					Arc::clone(&ctx),
				)?)
			}
			Extend {
				expressions,
			} => {
				let parent = parent_schema(&nodes, first_input(inputs)?)?;
				let expressions =
					expand_enum_groups(parent.as_ref(), expressions, |id| txn.sumtype(id))?;
				Node::Extend(ExtendOperator::new(
					parent,
					*operator_id,
					expressions,
					routines.clone(),
					runtime_context.clone(),
					Arc::clone(&ctx),
				)?)
			}
			Append {} => {
				let mut parent_schemas = Vec::with_capacity(inputs.len());
				for input_node_id in inputs {
					parent_schemas.push(parent_schema(&nodes, *input_node_id)?);
				}
				Node::Append(AppendOperator::from_flow(flow, *operator_id, inputs, parent_schemas)?)
			}
			Sort {
				..
			} => Node::Sort(SortOperator::new(parent_schema(&nodes, first_input(inputs)?)?, *operator_id)),
			SinkTableView {
				view,
			} => {
				require_parent(&nodes, first_input(inputs)?)?;
				Node::Sink(TableSink::new(*operator_id, txn.view(view)?, runtime_context.clone()))
			}
			SourceInlineData {
				..
			}
			| Gate {
				..
			}
			| Changes {
				..
			}
			| Join {
				..
			}
			| Aggregate {
				..
			}
			| Take {
				..
			}
			| Distinct {
				..
			}
			| Apply {
				..
			}
			| SinkRingBufferView {
				..
			}
			| SinkSeriesView {
				..
			}
			| SinkQueueView {
				..
			}
			| SinkSubscription {
				..
			}
			| Window {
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

fn parent_schema(nodes: &[(OperatorId, Node)], input: OperatorId) -> Result<Option<SchemaRef>, ValueError> {
	Ok(require_parent(nodes, input)?.output_schema())
}

#[cfg(test)]
mod tests;
