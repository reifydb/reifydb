// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::internal;
use reifydb_rql_evaluate::{
	memory::{Held, HeldMemory},
	stack::Variable,
};
use reifydb_value::{error, error::ValueError};

#[derive(Debug, Clone)]
pub struct Stack {
	variables: Vec<(Variable, Held)>,
	memory: HeldMemory,
}

impl Stack {
	pub fn new(memory: HeldMemory) -> Self {
		Self {
			variables: Vec::new(),
			memory,
		}
	}

	pub fn push(&mut self, value: Variable) {
		let held = self.memory.hold(value.heap_size());
		self.variables.push((value, held));
	}

	pub fn pop(&mut self) -> Result<Variable, ValueError> {
		self.variables.pop().map(|(value, _)| value).ok_or_else(|| error!(internal!("VM data stack underflow")))
	}

	pub fn truncate(&mut self, len: usize) {
		self.variables.truncate(len);
	}

	pub fn peek(&self) -> Option<&Variable> {
		self.variables.last().map(|(value, _)| value)
	}

	pub fn is_empty(&self) -> bool {
		self.variables.is_empty()
	}

	pub fn len(&self) -> usize {
		self.variables.len()
	}
}

impl Default for Stack {
	fn default() -> Self {
		Self::new(HeldMemory::default())
	}
}

#[derive(Debug, Clone)]
pub enum ControlFlow {
	Normal,
	Break,
	Continue,
	Return(Option<Variable>),
}

impl ControlFlow {
	pub fn is_normal(&self) -> bool {
		matches!(self, ControlFlow::Normal)
	}
}
