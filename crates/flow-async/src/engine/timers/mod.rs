// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod forget_passes_per_dispatch;
pub mod seal_slices_per_dispatch;
pub mod timer_rounds;
pub mod timers_per_dispatch;

use std::{
	collections::{BTreeSet, HashMap},
	mem::take,
};

use forget_passes_per_dispatch::ForgetPassesPerDispatch;
use reifydb_flow::txn::Intern;
use reifydb_flow_window::timer::{Timer, timer_runs};
use reifydb_model::{
	common::ChangeVersion,
	flow::dag::FlowDag,
	interface::{catalog::flow::OperatorId, change::Change},
	internal_err,
	key::operator::state::KeyspaceId,
	state::timer::TimerKind,
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};
use seal_slices_per_dispatch::SealSlicesPerDispatch;
use timer_rounds::TimerRounds;
use timers_per_dispatch::TimersPerDispatch;

use crate::{
	engine::{FlowEngineInner, dispatch::Node},
	operator::host::TxnHostContext,
	timer::wheel::TimerWheel,
	transaction::{FlowTransaction, source_watermark::SourceWatermarks},
};

impl FlowEngineInner {
	pub(crate) fn dispatch_due_timers<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		version: ChangeVersion,
		topo: &[OperatorId],
	) -> Result<u32, ValueError> {
		self.dispatch_capped_timers(txn, flow, version, topo, ForgetPassesPerDispatch::MAX)
	}

	pub(crate) fn dispatch_event_timers<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		version: ChangeVersion,
		topo: &[OperatorId],
	) -> Result<u32, ValueError> {
		self.dispatch_capped_timers(txn, flow, version, topo, ForgetPassesPerDispatch::EVENT)
	}

	pub fn take_forget_pass_held(&mut self) -> bool {
		take(&mut self.forget_pass_held)
	}

	pub fn take_timers_held(&mut self) -> bool {
		take(&mut self.timers_held)
	}

	fn dispatch_capped_timers<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		version: ChangeVersion,
		topo: &[OperatorId],
		forget_cap: ForgetPassesPerDispatch,
	) -> Result<u32, ValueError> {
		let sources = self.flow_watermark_sources(flow);
		if sources.is_empty() {
			return Ok(0);
		}
		self.forget_scans.apply(txn)?;
		self.row_scans.offer(txn);
		let mut fired_total = 0u32;
		let mut rounds = 0u32;
		let mut budget = TimersPerDispatch::MAX.timers();
		let mut forget_left = forget_cap.passes();
		let mut seal_slice_left = SealSlicesPerDispatch::MAX.slices();
		let mut held: Vec<(OperatorId, Timer)> = Vec::new();
		let mut cells_closed: BTreeSet<OperatorId> = BTreeSet::new();
		let mut oldest_first: Option<DateTime> = None;
		let mut oldest_last: Option<DateTime> = None;
		loop {
			let flow_watermark = SourceWatermarks::flow_watermark(&sources, txn)?;
			txn.set_flow_watermark(flow_watermark);
			let wheels = due_wheels(txn, flow, flow_watermark)?;
			if rounds == TimerRounds::MAX.rounds() && !wheels.is_empty() {
				if let Some(stuck) = oldest_first.filter(|first| oldest_last == Some(*first)) {
					panic!(
						"timer dispatch made no progress in {} rounds at version {}: an operator \
						 re-arms at the time it just fired, {} ms, with the flow watermark at {} ms",
						rounds,
						version.commit.0,
						stuck.to_millis(),
						flow_watermark.to_millis()
					);
				}
				self.timers_held = true;
				for (operator_id, timer) in held {
					TimerWheel::arm(operator_id, txn, &timer)?;
				}
				return Ok(fired_total);
			}
			let mut due: Vec<(OperatorId, Timer)> = Vec::new();
			for operator_id in wheels {
				if budget == 0 {
					break;
				}
				for timer in TimerWheel::pop_due(operator_id, txn, flow_watermark, budget)? {
					budget -= 1;
					if timer.kind == TimerKind::ForgetPass {
						if forget_left == 0 {
							self.forget_pass_held = true;
							held.push((operator_id, timer));
							continue;
						}
						forget_left -= 1;
					}
					if timer.kind == TimerKind::RowTtl
						&& let Some(sink) = self.durable_sinks.get(&(flow.id, operator_id))
						&& !self.row_scans.admit(
							operator_id,
							&timer,
							sink.row_keys(),
							flow_watermark,
						) {
						held.push((operator_id, timer));
						continue;
					}
					if timer.kind == TimerKind::SealSlice {
						if seal_slice_left == 0 {
							held.push((operator_id, timer));
							continue;
						}
						seal_slice_left -= 1;
					}
					if timer.kind == TimerKind::CellClose
						&& (!cells_closed.insert(operator_id)
							|| !self.cell_scans.admit(operator_id))
					{
						held.push((operator_id, timer));
						continue;
					}
					due.push((operator_id, timer));
				}
			}
			if due.is_empty() {
				for (operator_id, timer) in held {
					TimerWheel::arm(operator_id, txn, &timer)?;
				}
				return Ok(fired_total);
			}
			rounds += 1;
			oldest_last = due
				.iter()
				.filter(|(_, timer)| timer.kind != TimerKind::RowTtl)
				.map(|(_, timer)| timer.due)
				.min();
			if rounds == 1 {
				oldest_first = oldest_last;
			}

			due.sort_by(|(left_node, left), (right_node, right)| {
				(left.due, left_node.0, left.kind as u8, left.key.as_ref()).cmp(&(
					right.due,
					right_node.0,
					right.kind as u8,
					right.key.as_ref(),
				))
			});

			let mut pending: HashMap<OperatorId, Vec<Change>> = HashMap::new();
			let mut queue = due.into_iter().peekable();
			while let Some((operator_id, first)) = queue.next() {
				let mut chunk = vec![first];
				while let Some((_, timer)) = queue.next_if(|(next, _)| *next == operator_id) {
					chunk.push(timer);
				}
				fired_total += chunk.len() as u32;
				let Some(graph_node) = flow.get_operator(&operator_id) else {
					continue;
				};
				for run in timer_runs(chunk) {
					let node = match self.operators.get_mut(&(flow.id, operator_id)) {
						Some(operator) => Node::Operator(operator),
						None => match self.durable_sinks.get_mut(&(flow.id, operator_id)) {
							Some(sink) => Node::DurableSink(sink),
							None => continue,
						},
					};
					let outputs = match node {
						Node::Operator(operator)
							if operator.batches_timers()
								&& run[0].kind == TimerKind::Seal =>
						{
							let count = run.len();
							txn.set_batch_time(run.iter().map(|timer| timer.due).max());
							let mut host = TxnHostContext::with_forget(
								txn,
								operator.id(),
								operator.forget(),
							)
							.with_member_states(operator.member_states())
							.with_scans(&mut self.forget_scans);
							let outputs = operator.on_timers(&mut host, run)?;
							if outputs.len() != count {
								return internal_err!(
									"operator {} answered {} timer outputs for {} timers",
									operator_id.0,
									outputs.len(),
									count
								);
							}
							outputs
						}
						Node::Operator(operator) => {
							let mut outputs = Vec::with_capacity(run.len());
							for timer in run {
								txn.set_batch_time(Some(timer.due));
								let mut host = TxnHostContext::with_forget(
									txn,
									operator.id(),
									operator.forget(),
								)
								.with_member_states(operator.member_states())
								.with_scans(&mut self.forget_scans)
								.with_cell_scans(&mut self.cell_scans);
								outputs.push(operator.on_timer(&mut host, timer)?);
							}
							outputs
						}
						Node::DurableSink(sink) => {
							let mut outputs = Vec::with_capacity(run.len());
							for timer in run {
								txn.set_batch_time(Some(timer.due));
								outputs.push(
									txn.run_durable_sink_timer(&mut **sink, timer)?
								);
							}
							outputs
						}
					};
					for result in outputs.into_iter().flatten() {
						result.fan_out(
							operator_id,
							version,
							&graph_node.outputs,
							graph_node.ty.members().len(),
							&mut pending,
						)?;
					}
				}
			}
			self.run_topology(txn, flow, pending, topo)?;
		}
	}
}

fn due_wheels<T: FlowTransaction>(
	txn: &mut T,
	flow: &FlowDag,
	flow_watermark: DateTime,
) -> Result<Vec<OperatorId>, ValueError> {
	let mut heads: Vec<(DateTime, OperatorId)> = Vec::new();
	for operator_id in flow.get_operator_ids() {
		if !txn.operator_queue_has_wheel(operator_id)
			&& !txn.operator_queues_mut().touches(operator_id, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL)
		{
			continue;
		}
		if let Some(head) = TimerWheel::earliest(operator_id, txn)?
			&& head <= flow_watermark
		{
			heads.push((head, operator_id));
		}
	}
	heads.sort();
	Ok(heads.into_iter().map(|(_, operator_id)| operator_id).collect())
}

#[cfg(test)]
mod tests;
