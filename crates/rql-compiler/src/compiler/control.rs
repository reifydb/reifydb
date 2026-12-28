// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::{
	instruction::{Instruction, ScopeType},
	nodes,
	query::QueryPlan,
};
use reifydb_value::error::ValueError;

use crate::{
	compiler::{
		InstructionCompiler, LoopContext,
		materialize::{is_write, materialize_query_plan, refuse_non_query},
	},
	error::RqlError,
	plan::{
		physical,
		physical::{AppendPhysicalNode, PhysicalPlan},
	},
};

impl InstructionCompiler {
	pub(crate) fn compile_conditional(
		&mut self,
		node: physical::scripting::ConditionalNode,
	) -> Result<(), ValueError> {
		let mut end_patches: Vec<usize> = Vec::new();

		let false_jump = self.emit_conditional_jump(node.condition)?;
		self.emit(Instruction::EnterScope(ScopeType::Conditional));
		self.scope_depth += 1;
		self.compile_branch(node.then_branch)?;
		self.scope_depth -= 1;
		self.emit(Instruction::ExitScope);
		let end_jump = self.emit(Instruction::Jump(0));
		end_patches.push(end_jump);

		let else_if_start = self.current_addr();
		self.patch_jump_if_false_pop(false_jump, else_if_start);

		for else_if in node.else_ifs {
			let false_jump = self.emit_conditional_jump(else_if.condition)?;
			self.emit(Instruction::EnterScope(ScopeType::Conditional));
			self.scope_depth += 1;
			self.compile_branch(else_if.then_branch)?;
			self.scope_depth -= 1;
			self.emit(Instruction::ExitScope);
			let end_jump = self.emit(Instruction::Jump(0));
			end_patches.push(end_jump);

			let next_start = self.current_addr();
			self.patch_jump_if_false_pop(false_jump, next_start);
		}

		if let Some(else_branch) = node.else_branch {
			self.emit(Instruction::EnterScope(ScopeType::Conditional));
			self.scope_depth += 1;
			self.compile_branch(else_branch)?;
			self.scope_depth -= 1;
			self.emit(Instruction::ExitScope);
		}

		let end_addr = self.current_addr();
		for patch_idx in end_patches {
			self.patch_jump(patch_idx, end_addr);
		}

		self.emit(Instruction::Nop);
		Ok(())
	}

	fn compile_branch(&mut self, branch: Vec<PhysicalPlan>) -> Result<(), ValueError> {
		for plan in branch {
			self.compile_plan(plan)?;
		}
		Ok(())
	}

	fn compile_value_branch(&mut self, mut branch: Vec<PhysicalPlan>) -> Result<(), ValueError> {
		let Some(value) = branch.pop() else {
			self.emit(Instruction::PushNone);
			return Ok(());
		};
		self.compile_branch(branch)?;
		self.compile_value_plan(value)
	}

	pub(crate) fn compile_bound_plan(&mut self, plan: PhysicalPlan) -> Result<(), ValueError> {
		if !is_write(&plan) {
			return self.compile_value_plan(plan);
		}
		self.compile_plan(plan)?;
		let emit = self.instructions.pop();
		assert!(matches!(emit, Some(Instruction::Emit { .. })), "a write plan must end in Emit, got {emit:?}");
		Ok(())
	}

	pub(crate) fn compile_value_plan(&mut self, plan: PhysicalPlan) -> Result<(), ValueError> {
		match plan {
			PhysicalPlan::Conditional(node) => self.compile_conditional_value(node),
			PhysicalPlan::Scalar(node) => {
				self.emit(Instruction::EvalScalar(node));
				Ok(())
			}
			other => {
				let query = materialize_query_plan(other)?;
				self.emit(Instruction::Query(query));
				Ok(())
			}
		}
	}

	fn compile_conditional_value(&mut self, node: physical::scripting::ConditionalNode) -> Result<(), ValueError> {
		let mut end_patches: Vec<usize> = Vec::new();

		let false_jump = self.emit_conditional_jump(node.condition)?;
		self.emit(Instruction::EnterScope(ScopeType::Conditional));
		self.scope_depth += 1;
		self.compile_value_branch(node.then_branch)?;
		self.scope_depth -= 1;
		self.emit(Instruction::ExitScope);
		let end_jump = self.emit(Instruction::Jump(0));
		end_patches.push(end_jump);

		let else_if_start = self.current_addr();
		self.patch_jump_if_false_pop(false_jump, else_if_start);

		for else_if in node.else_ifs {
			let false_jump = self.emit_conditional_jump(else_if.condition)?;
			self.emit(Instruction::EnterScope(ScopeType::Conditional));
			self.scope_depth += 1;
			self.compile_value_branch(else_if.then_branch)?;
			self.scope_depth -= 1;
			self.emit(Instruction::ExitScope);
			let end_jump = self.emit(Instruction::Jump(0));
			end_patches.push(end_jump);

			let next_start = self.current_addr();
			self.patch_jump_if_false_pop(false_jump, next_start);
		}

		if let Some(else_branch) = node.else_branch {
			self.emit(Instruction::EnterScope(ScopeType::Conditional));
			self.scope_depth += 1;
			self.compile_value_branch(else_branch)?;
			self.scope_depth -= 1;
			self.emit(Instruction::ExitScope);
		} else {
			self.emit(Instruction::PushNone);
		}

		let end_addr = self.current_addr();
		for patch_idx in end_patches {
			self.patch_jump(patch_idx, end_addr);
		}

		Ok(())
	}

	pub(crate) fn compile_loop(&mut self, node: physical::scripting::LoopNode) -> Result<(), ValueError> {
		let loop_start = self.current_addr();

		self.emit(Instruction::EnterScope(ScopeType::Loop));
		self.scope_depth += 1;

		self.loop_stack.push(LoopContext {
			continue_addr: loop_start,
			break_patches: Vec::new(),
			outer_scope_depth: self.scope_depth - 1,
		});

		for plan in node.body {
			self.compile_plan(plan)?;
		}

		self.scope_depth -= 1;
		self.emit(Instruction::ExitScope);
		self.emit(Instruction::Jump(loop_start));

		let loop_end = self.current_addr();
		self.emit(Instruction::Nop);

		let ctx = self.loop_stack.pop().unwrap();
		for patch_idx in ctx.break_patches {
			self.patch_break_or_continue(patch_idx, loop_end);
		}
		Ok(())
	}

	pub(crate) fn compile_while(&mut self, node: physical::scripting::WhileNode) -> Result<(), ValueError> {
		let condition_addr = self.current_addr();
		let false_jump = self.emit_conditional_jump(node.condition)?;

		self.emit(Instruction::EnterScope(ScopeType::Loop));
		self.scope_depth += 1;

		self.loop_stack.push(LoopContext {
			continue_addr: condition_addr,
			break_patches: Vec::new(),
			outer_scope_depth: self.scope_depth - 1,
		});

		for plan in node.body {
			self.compile_plan(plan)?;
		}

		self.scope_depth -= 1;
		self.emit(Instruction::ExitScope);
		self.emit(Instruction::Jump(condition_addr));

		let loop_end = self.current_addr();
		self.emit(Instruction::Nop);

		self.patch_jump_if_false_pop(false_jump, loop_end);

		let ctx = self.loop_stack.pop().unwrap();
		for patch_idx in ctx.break_patches {
			self.patch_break_or_continue(patch_idx, loop_end);
		}
		Ok(())
	}

	pub(crate) fn compile_for(&mut self, node: physical::scripting::ForNode) -> Result<(), ValueError> {
		self.compile_plan_for_iterable(*node.iterable)?;

		self.emit(Instruction::EnterScope(ScopeType::Loop));
		self.scope_depth += 1;

		self.emit(Instruction::ForInit {
			variable_name: node.variable_name.clone(),
		});

		let for_next_addr = self.current_addr();
		let for_next_idx = self.emit(Instruction::ForNext {
			variable_name: node.variable_name,
			addr: 0,
		});

		self.emit(Instruction::EnterScope(ScopeType::Loop));
		self.scope_depth += 1;

		self.loop_stack.push(LoopContext {
			continue_addr: for_next_addr,
			break_patches: Vec::new(),
			outer_scope_depth: self.scope_depth - 1,
		});

		for plan in node.body {
			self.compile_plan(plan)?;
		}

		self.scope_depth -= 1;
		self.emit(Instruction::ExitScope);
		self.emit(Instruction::Jump(for_next_addr));

		self.scope_depth -= 1;
		let loop_end = self.current_addr();
		self.emit(Instruction::ExitScope);

		self.patch_for_next(for_next_idx, loop_end);

		let ctx = self.loop_stack.pop().unwrap();
		for patch_idx in ctx.break_patches {
			self.patch_break_or_continue(patch_idx, loop_end);
		}
		Ok(())
	}

	pub(crate) fn compile_plan_for_iterable(&mut self, plan: PhysicalPlan) -> Result<(), ValueError> {
		match plan {
			PhysicalPlan::TableScan(node) => {
				self.emit(Instruction::Query(QueryPlan::TableScan(node)));
			}
			PhysicalPlan::TableVirtualScan(node) => {
				self.emit(Instruction::Query(QueryPlan::TableVirtualScan(node)));
			}
			PhysicalPlan::ViewScan(node) => {
				self.emit(Instruction::Query(QueryPlan::ViewScan(node)));
			}
			PhysicalPlan::RingBufferScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RingBufferScan(node)));
			}
			PhysicalPlan::DictionaryScan(node) => {
				self.emit(Instruction::Query(QueryPlan::DictionaryScan(node)));
			}
			PhysicalPlan::SeriesScan(node) => {
				self.emit(Instruction::Query(QueryPlan::SeriesScan(node)));
			}
			PhysicalPlan::QueueScan(node) => {
				self.emit(Instruction::Query(QueryPlan::QueueScan(node)));
			}
			PhysicalPlan::IndexScan(node) => {
				self.emit(Instruction::Query(QueryPlan::IndexScan(node)));
			}
			PhysicalPlan::RowPointLookup(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::RowPointLookup(
					node,
				))?));
			}
			PhysicalPlan::PendingAccess(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::PendingAccess(
					node,
				))?));
			}
			PhysicalPlan::RowRangeScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::RowRangeScan(
					node,
				))?));
			}
			PhysicalPlan::PartitionParameterScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::PartitionParameterScan(node),
				)?));
			}
			PhysicalPlan::SeriesParameterScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::SeriesParameterScan(node),
				)?));
			}
			PhysicalPlan::InlineData(node) => {
				self.emit(Instruction::Query(QueryPlan::InlineData(node)));
			}
			PhysicalPlan::RemoteScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RemoteScan(node)));
			}
			PhysicalPlan::Generator(node) => {
				self.emit(Instruction::Query(QueryPlan::Generator(node)));
			}
			PhysicalPlan::Variable(node) => {
				self.emit(Instruction::Query(QueryPlan::Variable(node)));
			}
			PhysicalPlan::ReturningScan(node) => {
				self.emit(Instruction::Query(QueryPlan::ReturningScan(node)));
			}
			PhysicalPlan::Environment(node) => {
				self.emit(Instruction::Query(QueryPlan::Environment(node)));
			}
			PhysicalPlan::Scalar(node) => {
				self.emit(Instruction::EvalScalar(node));
			}

			PhysicalPlan::Aggregate(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Aggregate(node))?));
			}
			PhysicalPlan::Distinct(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Distinct(node))?));
			}
			PhysicalPlan::Assert(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Assert(node))?));
			}
			PhysicalPlan::AssertBlock(node) => {
				self.emit(Instruction::AssertBlock(nodes::AssertBlockNode {
					rql: node.rql,
					expect_error: node.expect_error,
					message: node.message,
				}));
			}
			PhysicalPlan::Filter(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Filter(node))?));
			}
			PhysicalPlan::Gate(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Gate(node))?));
			}
			PhysicalPlan::Changes(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Changes(node))?));
			}
			PhysicalPlan::JoinInner(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinInner(node))?));
			}
			PhysicalPlan::Returning(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Returning(node))?));
			}
			PhysicalPlan::JoinLeft(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinLeft(node))?));
			}
			PhysicalPlan::JoinNatural(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinNatural(node))?));
			}
			PhysicalPlan::Lookup(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Lookup(node))?));
			}
			PhysicalPlan::Take(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Take(node))?));
			}
			PhysicalPlan::Sort(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Sort(node))?));
			}
			PhysicalPlan::Map(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Map(node))?));
			}
			PhysicalPlan::Extend(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Extend(node))?));
			}
			PhysicalPlan::Patch(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Patch(node))?));
			}
			PhysicalPlan::Apply(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Apply(node))?));
			}
			PhysicalPlan::Window(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Window(node))?));
			}

			PhysicalPlan::Append(
				node @ AppendPhysicalNode::Query {
					..
				},
			) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Append(node))?));
			}

			other => return Err(refuse_non_query(&other)),
		}
		Ok(())
	}

	pub(crate) fn compile_break(&mut self) -> Result<(), ValueError> {
		let loop_ctx = self.loop_stack.last_mut().ok_or(RqlError::BreakOutsideLoop)?;
		let exit_scopes = self.scope_depth - loop_ctx.outer_scope_depth;
		let idx = self.emit(Instruction::Break {
			exit_scopes,
			addr: 0,
		});
		self.loop_stack.last_mut().unwrap().break_patches.push(idx);
		Ok(())
	}

	pub(crate) fn compile_continue(&mut self) -> Result<(), ValueError> {
		let loop_ctx = self.loop_stack.last().ok_or(RqlError::ContinueOutsideLoop)?;
		let exit_scopes = self.scope_depth - loop_ctx.outer_scope_depth;
		let continue_addr = loop_ctx.continue_addr;
		self.emit(Instruction::Continue {
			exit_scopes,
			addr: continue_addr,
		});
		Ok(())
	}
}
