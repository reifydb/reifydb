// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod forget_passes_per_dispatch;
pub mod seal_slices_per_dispatch;
pub mod timer_rounds;
pub mod timers_per_dispatch;

use std::collections::HashMap;

use forget_passes_per_dispatch::ForgetPassesPerDispatch;
use reifydb_core::{
	common::ChangeVersion,
	flow::dag::FlowDag,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		change::Change,
	},
	internal_err,
	key::operator::keyspace::timer::TimerWheelKey,
	state::timer::TimerKind,
};
use reifydb_flow::txn::Intern;
use reifydb_value::error::ValueError;
use seal_slices_per_dispatch::SealSlicesPerDispatch;
use timer_rounds::TimerRounds;
use timers_per_dispatch::TimersPerDispatch;

use crate::{
	engine::{FlowEngineInner, dispatch::Node},
	operator::host::TxnHostContext,
	timer::{Timer, TimerDue, registry::TimerStage, timer_runs, wheel::TimerWheel},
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
			let armed = self.file_foreign_arms(flow.id, txn.take_armed());
			self.timers.fold(flow.id, armed);
			return Ok(0);
		}

		let mut stage = self.timers.stage(flow.id);
		let fired = self.dispatch_staged_timers(txn, flow, version, topo, &sources, &mut stage, forget_cap)?;
		self.timers.apply(stage);
		Ok(fired)
	}

	fn file_foreign_arms(&mut self, flow: FlowId, armed: Vec<TimerDue>) -> Vec<TimerDue> {
		let mut own = Vec::with_capacity(armed.len());
		for entry in armed {
			match self.operator_owner(entry.operator_id) {
				Some(owner) if owner != flow => self.timers.fold(owner, vec![entry]),
				_ => own.push(entry),
			}
		}
		own
	}

	fn operator_owner(&self, operator: OperatorId) -> Option<FlowId> {
		self.operators
			.keys()
			.chain(self.durable_sinks.keys())
			.find(|(_, id)| *id == operator)
			.map(|(flow, _)| *flow)
	}

	#[allow(clippy::too_many_arguments)]
	fn dispatch_staged_timers<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		version: ChangeVersion,
		topo: &[OperatorId],
		sources: &[OperatorId],
		stage: &mut TimerStage,
		forget_cap: ForgetPassesPerDispatch,
	) -> Result<u32, ValueError> {
		let mut fired_total = 0u32;
		let mut rounds = 0u32;
		let mut budget = TimersPerDispatch::MAX.timers();
		let mut forget_left = forget_cap.passes();
		let mut seal_slice_left = SealSlicesPerDispatch::MAX.slices();
		let mut held: Vec<(OperatorId, Timer)> = Vec::new();
		let mut cursors: HashMap<OperatorId, TimerWheelKey> = HashMap::new();
		loop {
			let flow_watermark = SourceWatermarks::flow_watermark(sources, txn)?;
			txn.set_flow_watermark(flow_watermark);
			let armed = self.file_foreign_arms(flow.id, txn.take_armed());
			for entry in &armed {
				if cursors.get(&entry.operator_id).is_some_and(|cursor| entry.due <= cursor.due.0) {
					cursors.remove(&entry.operator_id);
				}
			}
			let mut due: Vec<(OperatorId, Timer)> = Vec::new();
			for candidate in stage.due_before(armed, flow_watermark) {
				if budget == 0 {
					break;
				}
				let operator_id = candidate.operator_id;
				let taken = TimerWheel::take_due(
					operator_id,
					txn,
					flow_watermark,
					budget,
					cursors.get(&operator_id),
				)?;
				for timer in taken.timers {
					budget -= 1;
					if timer.kind == TimerKind::ForgetPass {
						if forget_left == 0 {
							held.push((operator_id, timer));
							continue;
						}
						forget_left -= 1;
					}
					if timer.kind == TimerKind::SealSlice {
						if seal_slice_left == 0 {
							held.push((operator_id, timer));
							continue;
						}
						seal_slice_left -= 1;
					}
					due.push((operator_id, timer));
				}
				if let Some(resume) = taken.resume {
					cursors.insert(operator_id, resume);
				}
				stage.refresh(
					operator_id,
					taken.next.map(|due| TimerDue {
						operator_id,
						due,
					}),
				);
			}
			if due.is_empty() {
				let mut rearmed = Vec::with_capacity(held.len());
				for (operator_id, timer) in held {
					TimerWheel::arm(operator_id, txn, &timer)?;
					rearmed.push(TimerDue {
						operator_id,
						due: timer.due,
					});
				}
				stage.fold(rearmed);
				return Ok(fired_total);
			}
			rounds += 1;
			if rounds > TimerRounds::MAX.rounds() {
				let oldest = due.iter().map(|(_, timer)| timer.due).min().map(|at| at.to_millis());
				panic!(
					"timer dispatch did not reach quiescence within {} rounds at \
					 version {}: flow_watermark {} ms, {} timers still due, oldest armed at {:?} ms, \
					 {:?} ms behind the flow_watermark; a lag near zero means an operator re-arms \
					 what it just fired, a large lag means the flow_watermark jumped past a backlog",
					TimerRounds::MAX.rounds(),
					version.commit.0,
					flow_watermark.to_millis(),
					due.len(),
					oldest,
					oldest.map(|at| flow_watermark.to_millis() - at)
				);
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
							.with_member_states(operator.member_states());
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
								.with_member_states(operator.member_states());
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

#[cfg(test)]
mod tests;
