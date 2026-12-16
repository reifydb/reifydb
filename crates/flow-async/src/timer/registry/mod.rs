// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::interface::catalog::flow::{FlowId, OperatorId};
use reifydb_value::value::datetime::DateTime;

use crate::timer::TimerDue;

#[derive(Default)]
pub struct TimerRegistry {
	flows: HashMap<FlowId, HashMap<OperatorId, DateTime>>,
}

pub struct TimerStage {
	flow: FlowId,
	staged: TimerRegistry,
}

impl TimerStage {
	pub fn due_before(&mut self, armed: Vec<TimerDue>, flow_watermark: DateTime) -> Vec<TimerDue> {
		self.staged.due_before(armed, self.flow, flow_watermark)
	}

	pub fn refresh(&mut self, operator: OperatorId, next: Option<TimerDue>) {
		self.staged.refresh(self.flow, operator, next);
	}

	pub fn fold(&mut self, armed: Vec<TimerDue>) {
		self.staged.fold(self.flow, armed);
	}
}

impl TimerRegistry {
	pub fn stage(&self, flow: FlowId) -> TimerStage {
		let mut staged = TimerRegistry::default();
		if let Some(operators) = self.flows.get(&flow) {
			staged.flows.insert(flow, operators.clone());
		}
		TimerStage {
			flow,
			staged,
		}
	}

	pub fn apply(&mut self, stage: TimerStage) {
		let TimerStage {
			flow,
			mut staged,
		} = stage;
		match staged.flows.remove(&flow) {
			Some(operators) => {
				self.flows.insert(flow, operators);
			}
			None => {
				self.flows.remove(&flow);
			}
		}
	}

	pub fn due_before(&mut self, armed: Vec<TimerDue>, flow: FlowId, flow_watermark: DateTime) -> Vec<TimerDue> {
		self.fold(flow, armed);
		let Some(operators) = self.flows.get(&flow) else {
			return Vec::new();
		};
		if operators.values().min().is_none_or(|earliest| *earliest > flow_watermark) {
			return Vec::new();
		}
		operators
			.iter()
			.filter(|(_, due)| **due <= flow_watermark)
			.map(|(operator_id, due)| TimerDue {
				operator_id: *operator_id,
				due: *due,
			})
			.collect()
	}

	pub fn refresh(&mut self, flow: FlowId, operator: OperatorId, next: Option<TimerDue>) {
		let Some(operators) = self.flows.get_mut(&flow) else {
			return;
		};
		match next {
			Some(next) => {
				operators.insert(operator, next.due);
			}
			None => {
				operators.remove(&operator);
			}
		}
	}

	pub fn earliest(&self, flow: FlowId, operator: OperatorId) -> Option<DateTime> {
		self.flows.get(&flow).and_then(|operators| operators.get(&operator)).copied()
	}

	pub fn rebuild(&mut self, flow: FlowId, armed: Vec<TimerDue>) {
		self.flows.remove(&flow);
		self.fold(flow, armed);
	}

	pub fn remove_operator(&mut self, flow: FlowId, operator: OperatorId) {
		let Some(operators) = self.flows.get_mut(&flow) else {
			return;
		};
		operators.remove(&operator);
		if operators.is_empty() {
			self.flows.remove(&flow);
		}
	}

	pub fn remove_flow(&mut self, flow: FlowId) {
		self.flows.remove(&flow);
	}

	pub fn clear(&mut self) {
		self.flows.clear();
	}

	pub(crate) fn fold(&mut self, flow: FlowId, armed: Vec<TimerDue>) {
		if armed.is_empty() {
			return;
		}
		let operators = self.flows.entry(flow).or_default();
		for entry in armed {
			operators
				.entry(entry.operator_id)
				.and_modify(|earliest| *earliest = (*earliest).min(entry.due))
				.or_insert(entry.due);
		}
	}
}

#[cfg(test)]
mod tests;
