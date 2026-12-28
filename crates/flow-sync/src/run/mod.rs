// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeSet, HashMap, hash_map::Entry};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::txn::{Emit, FlowStorageTransaction, Intern};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	default::flow::apply_rows_max,
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId, object::ObjectId},
		change::{Change, ChangeOrigin, Diff},
		consolidate::consolidate_diffs,
	},
	internal_err,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	graph::build,
	node::Node,
	txn::{Changes, ClockNow, Lookup},
};

pub fn run<T: Changes + FlowStorageTransaction + Emit + Lookup + Intern + ClockNow>(
	txn: &mut T,
	routines: &Routines,
	runtime_context: &RuntimeContext,
) -> Result<(), ValueError> {
	let at = txn.cursor();
	if txn.entries_from(at).is_empty() {
		return Ok(());
	}

	let flows = order_flows(txn.transactional_flows()?);
	for flow in &flows {
		let mut nodes = build(txn, flow, routines, runtime_context)?;
		let pending = seed_entry_nodes(flow, &nodes, txn.entries_from(at), txn.now())?;
		if pending.is_empty() {
			continue;
		}
		run_topology(txn, flow, &mut nodes, pending)?;
	}

	let processed = txn.entries_from(at).len();
	txn.set_cursor(at + processed);
	Ok(())
}

pub fn flow_sources(flow: &FlowDag) -> BTreeSet<ObjectId> {
	flow.get_operator_ids()
		.filter_map(|id| flow.get_operator(&id).and_then(|operator| source_object(&operator.ty)))
		.collect()
}

pub fn run_flow<T: FlowStorageTransaction + Emit + Intern>(
	txn: &mut T,
	flow: &FlowDag,
	nodes: &mut [(OperatorId, Node)],
	change: Change,
) -> Result<(), ValueError> {
	let mut pending: HashMap<OperatorId, Vec<Change>> = HashMap::new();
	for operator_id in flow.topological_order() {
		let operator = flow.get_operator(operator_id).unwrap_or_else(|| {
			panic!("transactional flow {:?} orders operator {} it does not hold", flow.id, operator_id)
		});
		if source_object(&operator.ty).is_some_and(|source| change.origin == ChangeOrigin::Object(source)) {
			pending.insert(*operator_id, vec![change.clone()]);
		}
	}
	if pending.is_empty() {
		return internal_err!(
			"change from {:?} reaches no source of transactional flow {:?}",
			change.origin,
			flow.id
		);
	}
	run_topology(txn, flow, nodes, pending)
}

fn source_object(ty: &OperatorDef) -> Option<ObjectId> {
	match ty {
		OperatorDef::SourceTable {
			table,
			..
		} => Some(ObjectId::table(*table)),
		OperatorDef::SourceView {
			view,
		} => Some(ObjectId::view(*view)),
		_ => None,
	}
}

fn order_flows(mut flows: Vec<FlowDag>) -> Vec<FlowDag> {
	flows.sort_by_key(|flow| flow.id);
	let mut ordered = Vec::with_capacity(flows.len());
	while !flows.is_empty() {
		let ready = flows
			.iter()
			.position(|reader| !flows.iter().any(|writer| feeds(writer, reader)))
			.unwrap_or_else(|| {
				panic!(
					"transactional flows {:?} cannot be ordered: their views form a cycle",
					flows.iter().map(|flow| flow.id).collect::<Vec<_>>()
				)
			});
		ordered.push(flows.remove(ready));
	}
	ordered
}

fn feeds(writer: &FlowDag, reader: &FlowDag) -> bool {
	let written: Vec<ViewId> = writer
		.get_operator_ids()
		.filter_map(|id| match writer.get_operator(&id).map(|operator| &operator.ty) {
			Some(OperatorDef::SinkTableView {
				view,
			}) => Some(*view),
			_ => None,
		})
		.collect();
	reader.get_operator_ids().any(|id| {
		reader.get_operator(&id).is_some_and(
			|operator| matches!(&operator.ty, OperatorDef::SourceView { view } if written.contains(view)),
		)
	})
}

fn seed_entry_nodes(
	flow: &FlowDag,
	nodes: &[(OperatorId, Node)],
	entries: &[(ObjectId, Diff)],
	changed_at: DateTime,
) -> Result<HashMap<OperatorId, Vec<Change>>, ValueError> {
	let mut pending: HashMap<OperatorId, Vec<Change>> = HashMap::new();
	let mut consolidated: HashMap<ObjectId, Vec<Diff>> = HashMap::new();
	for operator_id in flow.topological_order() {
		let operator = flow.get_operator(operator_id).unwrap_or_else(|| {
			panic!("transactional flow {:?} orders operator {} it does not hold", flow.id, operator_id)
		});
		let Some(object) = source_object(&operator.ty) else {
			continue;
		};
		let diffs = match consolidated.entry(object) {
			Entry::Occupied(cached) => cached.into_mut(),
			Entry::Vacant(slot) => {
				let layout = match nodes.iter().find(|(id, _)| id == operator_id) {
					Some((_, node)) => node.output_layout()?,
					None => None,
				};
				slot.insert(consolidate_diffs(
					entries.iter()
						.filter(|(entry, _)| *entry == object)
						.map(|(_, diff)| diff.clone())
						.collect(),
					&|_| layout.as_ref(),
				)?)
			}
		};
		if diffs.is_empty() {
			continue;
		}
		pending.insert(
			*operator_id,
			vec![Change::from_object(
				object,
				ChangeVersion::from(CommitVersion(0)),
				diffs.clone(),
				changed_at,
			)],
		);
	}
	Ok(pending)
}

fn run_topology<T: FlowStorageTransaction + Emit + Intern>(
	txn: &mut T,
	flow: &FlowDag,
	nodes: &mut [(OperatorId, Node)],
	mut pending: HashMap<OperatorId, Vec<Change>>,
) -> Result<(), ValueError> {
	let mut keys: HashMap<OperatorId, RowLayout> = HashMap::new();
	for (operator_id, node) in nodes.iter() {
		if let Some(layout) = node.output_layout()? {
			keys.insert(*operator_id, layout);
		}
	}
	for (operator_id, node) in nodes.iter_mut() {
		let inbox = match pending.remove(operator_id) {
			Some(v) if !v.is_empty() => v,
			_ => continue,
		};

		let operator = flow.get_operator(operator_id).unwrap_or_else(|| {
			panic!("transactional flow {:?} built operator {} it does not hold", flow.id, operator_id)
		});

		let combined_output = dispatch_node(txn, *operator_id, node, inbox, &keys)?;
		if combined_output.diffs.is_empty() {
			continue;
		}

		for child_id in &operator.outputs {
			pending.entry(*child_id).or_default().push(combined_output.clone());
		}
	}
	Ok(())
}

fn dispatch_node<T: FlowStorageTransaction + Emit + Intern>(
	txn: &mut T,
	operator_id: OperatorId,
	node: &mut Node,
	inbox: Vec<Change>,
	keys: &HashMap<OperatorId, RowLayout>,
) -> Result<Change, ValueError> {
	let merged = Change::merge(inbox, &|origin| match origin {
		Some(ChangeOrigin::Flow(parent)) => keys.get(parent),
		_ => None,
	})?;
	let version = merged.version;
	let changed_at = merged.changed_at;
	let mut applied: Option<Change> = None;
	for batch in merged.into_batches(apply_rows_max()) {
		let output = node.apply(txn, batch.change)?;
		match &mut applied {
			Some(result) => {
				result.changed_at = result.changed_at.max(output.changed_at);
				result.diffs.extend(output.diffs);
			}
			None => applied = Some(output),
		}
	}
	let result = applied.expect("every change is applied at least once");
	Ok(Change::from_operator(operator_id, version, changed_at, result))
}

#[cfg(test)]
mod tests;
