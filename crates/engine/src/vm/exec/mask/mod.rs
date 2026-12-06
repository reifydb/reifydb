// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod jump;
pub(crate) mod merge;
pub(crate) mod return_value;

use std::collections::HashMap;

use arrow_buffer::BooleanBuffer;
use reifydb_evaluate::stack::Variable;
use reifydb_value::value::Value;

use crate::vm::vm::Vm;

pub(crate) fn value_is_truthy(value: &Value) -> bool {
	match value {
		Value::Bool(true) => true,
		Value::Bool(false) => false,
		Value::None {
			..
		} => false,
		Value::Int1(0) | Value::Int16(0) | Value::Int32(0) | Value::Int64(0) | Value::Int128(0) => false,
		Value::Uint1(0) | Value::Uint16(0) | Value::Uint32(0) | Value::Uint64(0) | Value::Uint128(0) => false,
		Value::Int1(_) | Value::Int16(_) | Value::Int32(_) | Value::Int64(_) | Value::Int128(_) => true,
		Value::Uint1(_) | Value::Uint16(_) | Value::Uint32(_) | Value::Uint64(_) | Value::Uint128(_) => true,
		Value::Utf8(s) => !s.is_empty(),
		_ => true,
	}
}

#[derive(Debug)]
pub(crate) struct MaskFrame {
	pub parent_mask: BooleanBuffer,

	pub then_mask: BooleanBuffer,

	pub else_mask: BooleanBuffer,

	pub else_addr: usize,

	pub end_addr: usize,

	pub phase: MaskPhase,

	pub stack_depth: usize,

	pub then_stack_delta: Vec<Variable>,

	pub then_var_snapshots: HashMap<String, Variable>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MaskPhase {
	Then,

	Else,
}

#[derive(Debug)]
pub(crate) struct LoopMaskState {
	pub parent_mask: BooleanBuffer,

	pub active_mask: BooleanBuffer,

	pub broken_mask: BooleanBuffer,

	pub loop_end_addr: usize,
}

impl<'a> Vm<'a> {
	pub(crate) fn effective_mask(&self) -> BooleanBuffer {
		let active = self.active_mask.clone().unwrap_or_else(|| BooleanBuffer::new_set(self.batch_size));
		match &self.returned_mask {
			Some(returned) => &active & &!returned,
			None => active,
		}
	}

	pub(crate) fn has_masked_return(&self) -> bool {
		self.is_masked() || self.pending_return.is_some()
	}

	pub(crate) fn is_masked(&self) -> bool {
		self.active_mask.is_some()
	}

	pub(crate) fn intersect_condition(&self, bool_bv: &BooleanBuffer) -> BooleanBuffer {
		let parent = self.effective_mask();
		if bool_bv.len() == parent.len() {
			&parent & bool_bv
		} else if bool_bv.len() == 1 {
			if bool_bv.value(0) {
				parent
			} else {
				BooleanBuffer::new_unset(parent.len())
			}
		} else {
			&parent & bool_bv
		}
	}
}

#[cfg(test)]
mod tests;
