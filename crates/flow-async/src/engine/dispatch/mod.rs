// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, iter};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::txn::Intern;
use reifydb_model::{
	common::ChangeVersion,
	default::flow::apply_rows_max,
	flow::{dag::FlowDag, operator::FlowNode},
	interface::{
		catalog::flow::{FlowId, OperatorId},
		change::{Change, ChangeBatch, ChangeOrigin},
	},
};
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use crate::{
	engine::FlowEngineInner,
	operator::{
		BoxedHostOperator, InputOrder, OperatorOutput, guard::enforce_apply_capabilities, host::TxnHostContext,
		sink::BoxedDurableSink,
	},
	transaction::FlowTransaction,
};

pub(crate) enum Node<'a> {
	Operator(&'a mut BoxedHostOperator),
	DurableSink(&'a mut BoxedDurableSink),
}

fn order_inbox(operator: &FlowNode, order: InputOrder, mut inbox: Vec<Change>) -> Vec<Change> {
	let arity = operator.inputs.len();
	if order == InputOrder::Declared || arity < 2 {
		return inbox;
	}
	inbox.sort_by_key(|change| match &change.origin {
		ChangeOrigin::Flow(node) => operator
			.inputs
			.iter()
			.position(|input| input == node)
			.map(|index| order.rank(index, arity))
			.unwrap_or(arity),
		_ => arity,
	});
	inbox
}

impl FlowEngineInner {
	pub(crate) fn seed_entry_nodes(
		&self,
		flow: &FlowDag,
		flow_id: FlowId,
		change: Change,
		pending: &mut HashMap<OperatorId, Vec<Change>>,
	) {
		match &change.origin {
			ChangeOrigin::Object(source) => {
				if let Some(registrations) = self.sources.get(source) {
					for (registered_flow_id, operator_id) in registrations {
						if *registered_flow_id != flow_id {
							continue;
						}
						if flow.get_operator(operator_id).is_none() {
							continue;
						}
						let routed = Change {
							origin: ChangeOrigin::Flow(*operator_id),
							version: change.version,
							diffs: change.diffs.clone(),
							changed_at: change.changed_at,
						};
						pending.entry(*operator_id).or_default().push(routed);
					}
				}
			}
			ChangeOrigin::Flow(operator_id) => {
				if flow.get_operator(operator_id).is_some() {
					pending.entry(*operator_id).or_default().push(change);
				}
			}
		}
	}

	pub(crate) fn inbox_layouts(
		&self,
		flow_id: FlowId,
		inbox: &[Change],
	) -> Result<HashMap<OperatorId, RowLayout>, ValueError> {
		let mut layouts = HashMap::new();
		let origins = inbox.iter().flat_map(|change| {
			iter::once(&change.origin).chain(change.diffs.iter().filter_map(|diff| diff.origin()))
		});
		for origin in origins {
			let ChangeOrigin::Flow(parent) = origin else {
				continue;
			};
			if layouts.contains_key(parent) {
				continue;
			}
			let Some(operator) = self.operators.get(&(flow_id, *parent)) else {
				continue;
			};
			if let Some(layout) = operator.output_layout()? {
				layouts.insert(*parent, layout);
			}
		}
		Ok(layouts)
	}

	pub(crate) fn dispatch_node<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow_id: FlowId,
		operator: &FlowNode,
		inbox: Vec<Change>,
	) -> Result<(ChangeVersion, OperatorOutput), ValueError> {
		let order = self
			.operators
			.get(&(flow_id, operator.id))
			.map(|operator| operator.input_order())
			.unwrap_or(InputOrder::Declared);
		let inbox = order_inbox(operator, order, inbox);
		let keys = self.inbox_layouts(flow_id, &inbox)?;
		let merged = Change::merge(inbox, &|origin| match origin {
			Some(ChangeOrigin::Flow(parent)) if *parent != operator.id => keys.get(parent),
			_ => None,
		})?;
		let version = merged.version;
		let changed_at = merged.changed_at;
		let result = self.apply(txn, flow_id, operator, merged)?;
		Ok((version, OperatorOutput::targeted(result.diffs, changed_at.max(result.changed_at))))
	}

	#[instrument(name = "flow::engine::apply", level = "debug", skip(self, txn, change, operator), fields(
		flow_id = flow_id.0,
		operator_id = operator.id.0,
		node_type = operator.ty.label(),
		num_parents = operator.inputs.len(),
		input_diffs = change.diffs.len(),
		input_rows = field::Empty,
		output_diffs = field::Empty,
		output_rows = field::Empty,
		lock_wait_us = field::Empty,
		apply_time_us = field::Empty
	))]
	fn apply<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow_id: FlowId,
		operator: &FlowNode,
		change: Change,
	) -> Result<OperatorOutput, ValueError> {
		let FlowEngineInner {
			operators,
			durable_sinks,
			runtime_context,
			..
		} = self;

		let lock_start = runtime_context.clock.instant();
		let mut node = match operators.get_mut(&(flow_id, operator.id)) {
			Some(operator) => Node::Operator(operator),
			None => Node::DurableSink(durable_sinks.get_mut(&(flow_id, operator.id)).unwrap()),
		};
		Span::current().record("lock_wait_us", lock_start.elapsed().as_micros() as u64);

		Span::current().record("input_rows", change.row_count());

		let apply_start = runtime_context.clock.instant();
		match &node {
			Node::Operator(operator) => {
				enforce_apply_capabilities(operator.id(), operator.capabilities(), &change)
			}
			Node::DurableSink(sink) => enforce_apply_capabilities(sink.id(), sink.capabilities(), &change),
		}
		let mut applied: Option<OperatorOutput> = None;
		for ChangeBatch {
			place,
			change: batch,
		} in change.into_batches(apply_rows_max())
		{
			let output = match &mut node {
				Node::Operator(operator) => {
					let mut host =
						TxnHostContext::with_forget(txn, operator.id(), operator.forget())
							.with_batch_place(place)
							.with_member_states(operator.member_states())
							.with_scans(&mut self.forget_scans);
					operator.apply(&mut host, batch)?
				}
				Node::DurableSink(sink) => {
					let written = txn.run_durable_sink(&mut ***sink, batch)?;
					OperatorOutput::all(written.diffs, written.changed_at)
				}
			};
			match &mut applied {
				Some(result) => result.append(operator.id, output)?,
				None => applied = Some(output),
			}
		}
		let result = applied.expect("every change is applied at least once");
		Span::current().record("apply_time_us", apply_start.elapsed().as_micros() as u64);
		Span::current().record("output_diffs", result.diffs.diff_count());
		Span::current().record("output_rows", result.diffs.row_count());
		Ok(result)
	}
}
