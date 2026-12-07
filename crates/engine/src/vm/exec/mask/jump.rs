// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_buffer::BooleanBuffer;
use reifydb_evaluate::{expression::branch::BranchLayout, stack::Variable};
use reifydb_rql::instruction::{Instruction, ScopeType};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::error::{RuntimeErrorKind, TypeError, ValueError};

use crate::vm::{
	exec::mask::{
		LoopMaskState, MaskFrame, MaskPhase,
		merge::{
			extract_bool_bitvec, merge_by_mask, named_types, scatter_merge_batches,
			scatter_merge_variables, variable_columns, variable_to_columns,
		},
	},
	vm::Vm,
};

impl<'a> Vm<'a> {
	pub(crate) fn exec_jump_if_false_pop_step(
		&mut self,
		instructions: &[Instruction],
		addr: usize,
	) -> Result<bool, ValueError> {
		if self.batch_size == 1 {
			return self.exec_jump_if_false_pop(addr);
		}
		let is_while_loop = instructions
			.get(self.ip + 1)
			.is_some_and(|next| matches!(next, Instruction::EnterScope(ScopeType::Loop)));

		if !(is_while_loop && self.loop_mask_stack.last().is_none_or(|s| s.loop_end_addr != addr)) {
			return self.exec_jump_if_false_pop_columnar(addr);
		}
		let var = self.stack.pop()?;
		let bool_bv = extract_bool_bitvec(&var)?;
		let parent = self.effective_mask();
		let candidate = self.intersect_condition(&bool_bv);

		if candidate == parent {
		} else if !candidate.has_true() {
			self.ip = addr;
			return Ok(true);
		} else {
			self.enter_loop_mask(addr, candidate);
		}
		Ok(false)
	}

	pub(crate) fn exec_jump_if_false_pop_columnar(&mut self, target_addr: usize) -> Result<bool, ValueError> {
		let var = self.stack.pop()?;
		let bool_bv = extract_bool_bitvec(&var)?;

		if let Some(loop_state) = self.loop_mask_stack.last_mut()
			&& loop_state.loop_end_addr == target_addr
		{
			let candidate = &loop_state.active_mask & &bool_bv;

			if !candidate.has_true() {
				let state = self.loop_mask_stack.pop().unwrap();
				self.active_mask = if self.loop_mask_stack.is_empty() && self.mask_stack.is_empty() {
					None
				} else {
					Some(state.parent_mask)
				};
				self.ip = target_addr;
				return Ok(true);
			}

			loop_state.active_mask = candidate.clone();
			self.active_mask = Some(candidate);
			return Ok(false);
		}

		let parent = self.effective_mask();
		let candidate = self.intersect_condition(&bool_bv);

		if candidate == parent {
			return Ok(false);
		}

		if !candidate.has_true() {
			self.ip = target_addr;
			return Ok(true);
		}

		let else_mask = &parent & &!&candidate;

		self.mask_stack.push(MaskFrame {
			parent_mask: parent,
			then_mask: candidate.clone(),
			else_mask,
			else_addr: target_addr,
			end_addr: 0,
			phase: MaskPhase::Then,
			stack_depth: self.stack.len(),
			then_stack_delta: Vec::new(),
			then_var_snapshots: HashMap::new(),
		});

		self.active_mask = Some(candidate);
		Ok(false)
	}

	pub(crate) fn exec_jump_if_true_pop_columnar(&mut self, target_addr: usize) -> Result<bool, ValueError> {
		let var = self.stack.pop()?;
		let bool_bv = extract_bool_bitvec(&var)?;

		let parent = self.effective_mask();

		let jumping = self.intersect_condition(&bool_bv);

		if !jumping.has_true() {
			return Ok(false);
		}

		if jumping == parent {
			self.ip = target_addr;
			return Ok(true);
		}

		let continuing = &parent & &!&jumping;

		self.mask_stack.push(MaskFrame {
			parent_mask: parent,
			then_mask: continuing.clone(),
			else_mask: jumping,
			else_addr: target_addr,
			end_addr: 0,
			phase: MaskPhase::Then,
			stack_depth: self.stack.len(),
			then_stack_delta: Vec::new(),
			then_var_snapshots: HashMap::new(),
		});

		self.active_mask = Some(continuing);
		Ok(false)
	}

	pub(crate) fn enter_loop_mask(&mut self, loop_end_addr: usize, active_rows: BooleanBuffer) {
		let parent = self.effective_mask();
		self.loop_mask_stack.push(LoopMaskState {
			parent_mask: parent,
			active_mask: active_rows.clone(),
			broken_mask: BooleanBuffer::new_unset(self.batch_size),
			loop_end_addr,
		});
		self.active_mask = Some(active_rows);
	}

	pub(crate) fn exec_break_masked(&mut self, exit_scopes: usize, addr: usize) -> Result<(), ValueError> {
		let breaking_rows = self.effective_mask();
		if let Some(loop_state) = self.loop_mask_stack.last_mut() {
			loop_state.broken_mask = &loop_state.broken_mask | &breaking_rows;

			let remaining = &loop_state.active_mask & &!&breaking_rows;
			loop_state.active_mask = remaining.clone();

			if !remaining.has_true() {
				for _ in 0..exit_scopes {
					self.symbols.exit_scope()?;
				}
				let state = self.loop_mask_stack.pop().unwrap();
				self.active_mask = if self.loop_mask_stack.is_empty() && self.mask_stack.is_empty() {
					None
				} else {
					Some(state.parent_mask)
				};
				self.ip = addr;
			} else {
				self.active_mask = Some(remaining);
			}
		} else {
			for _ in 0..exit_scopes {
				self.symbols.exit_scope()?;
			}
			self.ip = addr;
		}
		Ok(())
	}

	pub(crate) fn exec_continue_masked(&mut self, exit_scopes: usize, addr: usize) -> Result<(), ValueError> {
		let continuing_rows = self.effective_mask();
		if let Some(loop_state) = self.loop_mask_stack.last_mut() {
			let remaining = &loop_state.active_mask & &!&continuing_rows;

			if !remaining.has_true() {
				for _ in 0..exit_scopes {
					self.symbols.exit_scope()?;
				}

				loop_state.active_mask = &loop_state.parent_mask & &!&loop_state.broken_mask;
				self.active_mask = Some(loop_state.active_mask.clone());
				self.ip = addr;
			} else {
				loop_state.active_mask = remaining.clone();
				self.active_mask = Some(remaining);
			}
		} else {
			for _ in 0..exit_scopes {
				self.symbols.exit_scope()?;
			}
			self.ip = addr;
		}
		Ok(())
	}

	pub(crate) fn exec_jump_masked(&mut self, addr: usize) -> Result<bool, ValueError> {
		if let Some(frame) = self.mask_stack.last_mut()
			&& frame.phase == MaskPhase::Then
		{
			let stack_delta: Vec<Variable> = {
				let mut delta = Vec::new();
				while self.stack.len() > frame.stack_depth {
					delta.push(self.stack.pop()?);
				}
				delta.reverse();
				delta
			};
			frame.then_stack_delta = stack_delta;

			frame.end_addr = addr;
			frame.phase = MaskPhase::Else;
			self.active_mask = Some(frame.else_mask.clone());
			self.ip = frame.else_addr;
			return Ok(true);
		}

		self.iteration_count += 1;
		if self.iteration_count > 10_000 {
			return Err(TypeError::Runtime {
				kind: RuntimeErrorKind::MaxIterationsExceeded {
					limit: 10_000,
				},
				message: format!("Loop exceeded maximum iteration limit of {}", 10_000),
			}
			.into());
		}
		self.ip = addr;
		Ok(true)
	}

	pub(crate) fn check_mask_merge_point(&mut self) -> Result<bool, ValueError> {
		let should_merge =
			self.mask_stack.last().is_some_and(|f| f.phase == MaskPhase::Else && self.ip == f.end_addr);

		if !should_merge {
			return Ok(false);
		}

		let frame = self.mask_stack.pop().unwrap();

		let mut else_stack_delta = Vec::new();
		while self.stack.len() > frame.stack_depth {
			else_stack_delta.push(self.stack.pop()?);
		}
		else_stack_delta.reverse();

		let total_len = self.batch_size;
		for (then_var, else_var) in frame.then_stack_delta.iter().zip(else_stack_delta.iter()) {
			if let (Some(then_columns), Some(else_columns)) =
				(variable_columns(then_var), variable_columns(else_var))
			{
				let name = self.udf_call.fragment.text();
				BranchLayout::new(named_types(then_columns, name)?)
					.admit(named_types(else_columns, name)?, &self.udf_call.fragment)?;
			}
			let merged = scatter_merge_variables(
				then_var,
				else_var,
				&frame.then_mask,
				&frame.else_mask,
				total_len,
			)?;
			self.stack.push(merged);
		}

		for (name, then_snapshot) in &frame.then_var_snapshots {
			if let Some(current) = self.symbols.get(name) {
				let then_cols = variable_to_columns(then_snapshot)?;
				let else_cols = variable_to_columns(current)?;
				let merged_cols = scatter_merge_batches(
					&then_cols,
					&else_cols,
					&frame.then_mask,
					&frame.else_mask,
					total_len,
				)?;
				self.symbols.reassign(name.clone(), Variable::columns(merged_cols))?;
			}
		}

		if self.mask_stack.is_empty() {
			self.active_mask = None;
		} else {
			self.active_mask = Some(frame.parent_mask);
		}

		Ok(true)
	}

	pub(crate) fn exec_store_var_masked(
		&mut self,
		name: &str,
		new_value: Variable,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let mask = self.effective_mask();

		match self.symbols.get(name) {
			Some(existing) => {
				let existing_cols = variable_to_columns(existing)?;
				let new_cols = variable_to_columns(&new_value)?;
				let (existing_cols, new_cols) = if self.udf_call.return_type.is_some() {
					let (existing_cols, new_cols) =
						self.fill_none_columns(&existing_cols, &new_cols, statement)?;
					self.align_types(&existing_cols, &new_cols, statement)?
				} else {
					let name = self.udf_call.fragment.text();
					BranchLayout::new(named_types(&existing_cols, name)?)
						.admit(named_types(&new_cols, name)?, &self.udf_call.fragment)?;
					let (new_cols, existing_cols) =
						self.fill_none_columns(&new_cols, &existing_cols, statement)?;
					(existing_cols, new_cols)
				};
				let merged = merge_by_mask(&existing_cols, &new_cols, &mask)?;
				self.symbols.reassign(name.to_string(), Variable::columns(merged))?;
			}
			None => {
				self.symbols.reassign(name.to_string(), new_value)?;
			}
		}

		if let Some(frame) = self.mask_stack.last_mut()
			&& frame.phase == MaskPhase::Then
			&& let Some(current) = self.symbols.get(name)
		{
			frame.then_var_snapshots.insert(name.to_string(), current.clone());
		}

		Ok(())
	}
}
