// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_flow_window::{coord::ByDateTime, state::seal::rule::output_watermark};
use reifydb_model::{
	common::TimeDomain,
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{FlowId, OperatorId},
		object::ObjectId,
	},
	internal_err,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration},
};

use crate::{
	engine::{FlowEngineInner, output_watermark_hold::owed::OwedTimers},
	operator::BoxedHostOperator,
	transaction::{
		FlowTransaction,
		source_watermark::{SourceWatermarks, UNSEEN},
	},
};

mod owed;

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
			flow_watermark,
		};
		let output_watermarks = output_watermarks(txn, flow, &self.operators, topo, &lookups, &sources, &owed)?;

		let mut held: OutputWatermarkHolds = Vec::with_capacity(sinks.len());
		for (object, operator_id) in sinks.iter().copied() {
			let Some(output_watermark) = output_watermarks.get(&operator_id) else {
				continue;
			};
			if *output_watermark <= UNSEEN {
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

fn output_watermarks<T: FlowTransaction>(
	txn: &mut T,
	flow: &FlowDag,
	operators: &BTreeMap<(FlowId, OperatorId), BoxedHostOperator>,
	topo: &[OperatorId],
	lookups: &[OperatorId],
	domains: &[(OperatorId, TimeDomain)],
	owed: &OwedTimers,
) -> Result<BTreeMap<OperatorId, DateTime>, ValueError> {
	let mut computed: BTreeMap<OperatorId, DateTime> = BTreeMap::new();
	let mut domain_of: BTreeMap<OperatorId, TimeDomain> = domains.iter().copied().collect();
	let mut per_child: BTreeMap<(OperatorId, OperatorId), DateTime> = BTreeMap::new();

	for operator_id in topo {
		let Some(node) = flow.get_operator(operator_id) else {
			continue;
		};

		let input = if node.ty.declares_time() {
			Some(SourceWatermarks::source_watermark(*operator_id, txn)?)
		} else {
			let mut merge = DomainMerge::default();
			for source in &node.inputs {
				let Some(output_watermark) = per_child
					.get(&(*source, *operator_id))
					.or_else(|| computed.get(source))
					.copied()
				else {
					continue;
				};
				let Some(domain) = domain_of.get(source).copied() else {
					return internal_err!(
						"operator {} reads input {} whose time domain was never resolved",
						operator_id.0,
						source.0
					);
				};
				merge.add(domain, output_watermark);
			}
			if lookups.contains(operator_id) {
				let right = SourceWatermarks::source_watermark(*operator_id, txn)?;
				let Some(right_domain) = domains
					.iter()
					.find(|(source, _)| source == operator_id)
					.map(|(_, domain)| *domain)
				else {
					return internal_err!(
						"lookup {} has no resolved time domain for its right side",
						operator_id.0
					);
				};
				merge.add(right_domain, right);
			}
			domain_of.insert(*operator_id, merge.domain());
			merge.merged()
		};

		let Some(uncapped) = input else {
			continue;
		};
		let input = owed.cap(txn, *operator_id, uncapped)?;

		let operator = operators.get(&(flow.id, *operator_id));
		let held = |input: DateTime, span: Option<Duration>| {
			span.map_or(input, |span| output_watermark(ByDateTime(input), span).0)
		};
		let member_spans = operator.map(|operator| operator.member_seal_spans()).unwrap_or_default();
		if !member_spans.is_empty() {
			let caps = owed.member_caps(txn, *operator_id, uncapped, member_spans.len())?;
			for ((child, span), capped) in node.outputs.iter().zip(member_spans).zip(caps) {
				per_child.insert((*operator_id, *child), held(capped, span));
			}
		}

		computed.insert(*operator_id, held(input, operator.and_then(|operator| operator.seal_span())));
	}

	Ok(computed)
}

#[derive(Default)]
struct DomainMerge {
	processing: Option<DateTime>,
	event: Option<DateTime>,
}

impl DomainMerge {
	fn add(&mut self, domain: TimeDomain, watermark: DateTime) {
		match domain {
			TimeDomain::Processing => {
				self.processing =
					Some(self.processing.map_or(watermark, |current| current.max(watermark)))
			}
			TimeDomain::Event => {
				self.event = Some(self.event.map_or(watermark, |current| current.min(watermark)))
			}
		}
	}

	fn merged(&self) -> Option<DateTime> {
		match (self.processing, self.event) {
			(Some(processing), Some(event)) => Some(processing.min(event)),
			(only, None) | (None, only) => only,
		}
	}

	fn domain(&self) -> TimeDomain {
		match self.event {
			Some(_) => TimeDomain::Event,
			None => TimeDomain::Processing,
		}
	}
}

#[cfg(test)]
mod tests;
