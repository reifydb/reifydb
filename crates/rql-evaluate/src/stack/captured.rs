// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, mem::size_of, sync::Arc};

use crate::{
	memory::{Held, HeldMemory},
	stack::Variable,
};

pub type Captured = HashMap<String, Arc<CapturedVariable>>;

#[derive(Debug)]
pub struct CapturedVariable {
	variable: Variable,
	_held: Held,
}

impl CapturedVariable {
	pub fn share(variable: Variable, memory: &HeldMemory) -> Arc<Self> {
		Arc::new(Self {
			_held: memory.hold(size_of::<Self>() + variable.heap_size()),
			variable,
		})
	}

	pub fn variable(&self) -> &Variable {
		&self.variable
	}

	fn take_captured(&mut self) -> Captured {
		match &mut self.variable {
			Variable::Closure(closure) => mem::take(&mut closure.captured),
			_ => Captured::new(),
		}
	}
}

impl Drop for CapturedVariable {
	fn drop(&mut self) {
		let mut pending: Vec<Arc<Self>> = self.take_captured().into_values().collect();
		while let Some(shared) = pending.pop() {
			if let Some(mut last) = Arc::into_inner(shared) {
				pending.extend(last.take_captured().into_values());
			}
		}
	}
}
