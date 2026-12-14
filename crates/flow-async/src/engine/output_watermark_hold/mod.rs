// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::{
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{FlowId, OperatorId},
		object::ObjectId,
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration},
};

use crate::{
	engine::FlowEngineInner,
	operator::{
		BoxedHostOperator,
		state::seal::rule::{SEAL_GATE_STEP, output_watermark},
	},
	timer::registry::TimerRegistry,
	transaction::{FlowTransaction, source_watermark::SourceWatermarks},
	window::coord::ByDateTime,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputWatermarkHold {
	pub object: ObjectId,
	pub output_watermark: DateTime,
}

pub type OutputWatermarkHolds = Vec<OutputWatermarkHold>;

impl FlowEngineInner {
	pub fn holds<T: FlowTransaction>(
		&self,
		txn: &mut T,
		flow_id: FlowId,
	) -> Result<OutputWatermarkHolds, ValueError> {
		let Some(flow) = self.flows.get(&flow_id) else {
			return Ok(Vec::new());
		};

		let Some(sinks) = self.sinks_by_flow.get(&flow_id) else {
			return Ok(Vec::new());
		};

		if sinks.is_empty() {
			return Ok(Vec::new());
		}

		let topo = flow.topological_order();
		let lookups: Vec<OperatorId> = self
			.lookup_sources
			.values()
			.flatten()
			.filter(|(registered, _)| *registered == flow_id)
			.map(|(_, operator)| *operator)
			.collect();
		let sources = self.flow_watermark_sources(flow);
		let flow_watermark = if sources.is_empty() {
			None
		} else {
			Some(SourceWatermarks::flow_watermark(&sources, txn)?)
		};
		let owed = OwedTimers {
			timers: &self.timers,
			flow_watermark,
		};
		let output_watermarks = output_watermarks(txn, flow, &self.operators, topo, &lookups, &owed)?;

		let mut held: OutputWatermarkHolds = Vec::with_capacity(sinks.len());
		for (object, operator_id) in sinks.iter().copied() {
			let Some(output_watermark) = output_watermarks.get(&operator_id) else {
				continue;
			};
			if output_watermark.to_millis() == 0 {
				continue;
			}
			held.push(OutputWatermarkHold {
				object,
				output_watermark: *output_watermark,
			});
		}
		Ok(held)
	}
}

struct OwedTimers<'a> {
	timers: &'a TimerRegistry,
	flow_watermark: Option<DateTime>,
}

impl OwedTimers<'_> {
	fn cap(&self, flow: FlowId, operator: OperatorId, input: DateTime) -> DateTime {
		match (self.flow_watermark, self.timers.earliest(flow, operator)) {
			(Some(flow_watermark), Some(due)) if due <= flow_watermark => {
				input.min(due.checked_sub(SEAL_GATE_STEP).unwrap_or(due))
			}
			_ => input,
		}
	}
}

fn output_watermarks<T: FlowTransaction>(
	txn: &mut T,
	flow: &FlowDag,
	operators: &BTreeMap<(FlowId, OperatorId), BoxedHostOperator>,
	topo: &[OperatorId],
	lookups: &[OperatorId],
	owed: &OwedTimers,
) -> Result<BTreeMap<OperatorId, DateTime>, ValueError> {
	let mut computed: BTreeMap<OperatorId, DateTime> = BTreeMap::new();
	let mut per_child: BTreeMap<(OperatorId, OperatorId), DateTime> = BTreeMap::new();

	for operator_id in topo {
		let Some(node) = flow.get_operator(operator_id) else {
			continue;
		};

		let input = if node.ty.declares_time() {
			Some(SourceWatermarks::source_watermark(*operator_id, txn)?)
		} else {
			let mut merged: Option<DateTime> = None;
			for source in &node.inputs {
				let Some(output_watermark) = per_child
					.get(&(*source, *operator_id))
					.or_else(|| computed.get(source))
					.copied()
				else {
					continue;
				};
				merged = Some(merged
					.map_or(output_watermark, |current: DateTime| current.min(output_watermark)));
			}
			if lookups.contains(operator_id) {
				let right = SourceWatermarks::source_watermark(*operator_id, txn)?;
				merged = Some(merged.map_or(right, |current: DateTime| current.min(right)));
			}
			merged
		};

		let Some(input) = input else {
			continue;
		};
		let input = owed.cap(flow.id, *operator_id, input);

		let operator = operators.get(&(flow.id, *operator_id));
		let held =
			|span: Option<Duration>| span.map_or(input, |span| output_watermark(ByDateTime(input), span).0);
		let member_spans = operator.map(|operator| operator.member_seal_spans()).unwrap_or_default();
		for (child, span) in node.outputs.iter().zip(member_spans) {
			per_child.insert((*operator_id, *child), held(span));
		}

		computed.insert(*operator_id, held(operator.and_then(|operator| operator.seal_span())));
	}

	Ok(computed)
}

#[cfg(test)]
mod tests;
