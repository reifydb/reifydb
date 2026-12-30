// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::result_set::ResultSet;
use reifydb_model::internal_error;
use reifydb_rql_plan::instruction::Instruction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::{
	services::Services,
	vm::{
		Vm,
		frame::{CallKind, Resume},
		suspend::{Outcome, QueryThen},
	},
	volcano::query::WaitId,
};

enum Step {
	Finished,
	Entered,
	Paused(WaitId),
}

impl Vm {
	pub(crate) fn run(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		instructions: &Arc<[Instruction]>,
		result: &mut Vec<ResultSet>,
	) -> Result<Outcome, ValueError> {
		let base = self.frames.len();
		self.push_base_frame(Arc::clone(instructions));
		self.drive(services, tx, base, result)
	}

	pub(crate) fn resume(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<ResultSet>,
	) -> Result<Outcome, ValueError> {
		if self.suspended.is_none() {
			return Err(internal_error!("VM has no paused work to resume"));
		}
		let base = self
			.frames
			.iter()
			.rposition(|frame| matches!(frame.kind, CallKind::Base))
			.ok_or_else(|| internal_error!("VM has no paused run to resume"))?;
		self.drive(services, tx, base, result)
	}

	fn drive(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		base: usize,
		result: &mut Vec<ResultSet>,
	) -> Result<Outcome, ValueError> {
		let outcome = self.run_frames(services, tx, base, result);
		match &outcome {
			Ok(Outcome::Paused(_)) => return outcome,
			Ok(Outcome::Done) => self.emitted.append(&mut self.frames[base].emitted),
			Err(error) => self.unwind_call_frames(tx, base + 1, error),
		}
		self.symbols.truncate_scopes(self.frames[base].scope_depth);
		self.frames.truncate(base);
		outcome
	}

	fn run_frames(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		base: usize,
		result: &mut Vec<ResultSet>,
	) -> Result<Outcome, ValueError> {
		let mut resume = Resume::Running;
		loop {
			match self.step_frames(services, tx, base, result, resume) {
				Ok(outcome) => return Ok(outcome),
				Err(error) => resume = self.catch_in_assert_frame(tx, base, error)?,
			}
		}
	}

	fn step_frames(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		base: usize,
		result: &mut Vec<ResultSet>,
		mut resume: Resume,
	) -> Result<Outcome, ValueError> {
		loop {
			while let Resume::Finished = resume {
				if self.frames.len() - 1 == base {
					return Ok(Outcome::Done);
				}
				resume = self.with_body_tx(tx, |vm, tx| vm.finish_call_frame(services, tx))?;
			}
			match self.with_body_tx(tx, |vm, tx| vm.run_top_body(services, tx, base, result))? {
				Step::Finished => resume = Resume::Finished,
				Step::Entered => {}
				Step::Paused(wait) => return Ok(Outcome::Paused(wait)),
			}
		}
	}

	fn run_top_body(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		base: usize,
		result: &mut Vec<ResultSet>,
	) -> Result<Step, ValueError> {
		let top = self.frames.len() - 1;
		let body = Arc::clone(&self.frames[top].body);
		if top == base {
			return self.run_body(services, tx, &body, result);
		}
		let mut frame_result = mem::take(&mut self.frames[top].result);
		let step = self.run_body(services, tx, &body, &mut frame_result)?;
		self.frames[top].result = frame_result;
		Ok(step)
	}

	fn catch_in_assert_frame(
		&mut self,
		tx: &mut Transaction<'_>,
		base: usize,
		mut error: ValueError,
	) -> Result<Resume, ValueError> {
		while let Some(index) = self.innermost_assert_frame(base) {
			self.unwind_call_frames(tx, index + 1, &error);
			if let Some(CallKind::Assert(assert)) = self.unwind_top_frame(tx, &error) {
				match assert.caught(error) {
					Ok(diagnostic) => {
						self.stack.push(diagnostic);
						return Ok(self.resume_caller());
					}
					Err(rethrown) => error = rethrown,
				}
			}
		}
		Err(error)
	}

	fn innermost_assert_frame(&self, base: usize) -> Option<usize> {
		self.frames
			.iter()
			.enumerate()
			.skip(base + 1)
			.rev()
			.find(|(_, frame)| matches!(frame.kind, CallKind::Assert(_)))
			.map(|(index, _)| index)
	}

	fn run_body(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		instructions: &[Instruction],
		result: &mut Vec<ResultSet>,
	) -> Result<Step, ValueError> {
		let params = Arc::clone(self.params());
		let params = params.as_ref();
		let statement = tx.context().statement;
		let depth = self.frames.len();
		while self.ip < instructions.len() {
			self.symbols.memory().check()?;
			tx.refuse_if_stopped()?;
			if let Some(work) = self.suspended.take() {
				if let Some(wait) = self.continue_suspended(services, tx, work, result)? {
					return Ok(Step::Paused(wait));
				}
				continue;
			}
			match &instructions[self.ip] {
				Instruction::Halt => return Ok(Step::Finished),
				Instruction::Nop => {}

				Instruction::PushConst(v) => self.exec_push_const(v)?,
				Instruction::MakeList {
					count,
				} => self.exec_make_list(*count)?,
				Instruction::MakeRecord {
					fields,
				} => self.exec_make_record(fields)?,
				Instruction::PushLifted {
					index,
					..
				} => {
					return Err(internal_error!(
						"lifted literal {} reached the vm before the copy step restored it",
						index
					));
				}
				Instruction::PushNone => self.exec_push_none()?,
				Instruction::Pop => self.exec_pop()?,
				Instruction::Dup => self.exec_dup()?,

				Instruction::LoadVar(f) => self.exec_load_var(f)?,
				Instruction::StoreVar(f) => {
					self.register_enums(services, tx)?;
					self.exec_store_var(f)?;
				}
				Instruction::DeclareVar(f) => {
					self.register_enums(services, tx)?;
					self.exec_declare_var(f)?
				}
				Instruction::FieldAccess {
					object,
					field,
				} => self.exec_field_access(object, field)?,

				Instruction::Add => self.exec_add(&statement)?,
				Instruction::Sub => self.exec_sub(&statement)?,
				Instruction::Mul => self.exec_mul(&statement)?,
				Instruction::Div => self.exec_div(&statement)?,
				Instruction::Rem => self.exec_rem(&statement)?,
				Instruction::Negate => self.exec_negate(&statement)?,
				Instruction::LogicNot => self.exec_logic_not(&statement)?,

				Instruction::CmpEq => self.exec_cmp_eq(&statement)?,
				Instruction::CmpNe => self.exec_cmp_ne(&statement)?,
				Instruction::CmpLt => self.exec_cmp_lt(&statement)?,
				Instruction::CmpLe => self.exec_cmp_le(&statement)?,
				Instruction::CmpGt => self.exec_cmp_gt(&statement)?,
				Instruction::CmpGe => self.exec_cmp_ge(&statement)?,

				Instruction::LogicAnd => self.exec_logic_and(&statement)?,
				Instruction::LogicOr => self.exec_logic_or(&statement)?,
				Instruction::LogicXor => self.exec_logic_xor(&statement)?,
				Instruction::Between => self.exec_between(&statement)?,
				Instruction::InList {
					count,
					negated,
				} => self.exec_in_list(*count, *negated, &statement)?,
				Instruction::Cast(target) => self.exec_cast(target, &statement)?,

				Instruction::Jump(addr) => {
					self.exec_jump(*addr)?;
					continue;
				}
				Instruction::JumpIfFalsePop(addr) => {
					if self.exec_jump_if_false_pop(*addr)? {
						continue;
					}
				}
				Instruction::JumpIfTruePop(addr) => {
					if self.exec_jump_if_true_pop(*addr)? {
						continue;
					}
				}
				Instruction::SkipRight {
					on,
					addr,
				} => {
					if self.exec_skip_right(*on, *addr)? {
						continue;
					}
				}
				Instruction::EnterScope(_) => self.exec_enter_scope(),
				Instruction::ExitScope => self.exec_exit_scope()?,
				Instruction::Break {
					exit_scopes,
					addr,
				} => {
					self.exec_break(*exit_scopes, *addr)?;
					continue;
				}
				Instruction::Continue {
					exit_scopes,
					addr,
				} => {
					self.exec_continue(*exit_scopes, *addr)?;
					continue;
				}

				Instruction::ForInit {
					variable_name,
				} => {
					self.register_enums(services, tx)?;
					self.exec_for_init(variable_name)?
				}
				Instruction::ForNext {
					variable_name,
					addr,
				} => {
					if self.exec_for_next(variable_name, *addr)? {
						continue;
					}
				}

				Instruction::DefineFunction(node) => self.exec_define_function(node)?,
				Instruction::Call {
					name,
					arity,
					is_procedure_call,
					type_arguments,
				} => {
					self.exec_call(services, tx, name, *arity, *is_procedure_call, type_arguments)?;
					if self.frames.len() != depth {
						return Ok(Step::Entered);
					}
				}
				Instruction::ReturnValue => {
					self.exec_return_value()?;
					return Ok(Step::Finished);
				}
				Instruction::ReturnVoid => {
					self.exec_return_void();
					return Ok(Step::Finished);
				}
				Instruction::DefineClosure(def) => self.exec_define_closure(def),

				Instruction::Emit {
					column,
				} => {
					let call_column = self.call_result_column.take();
					let column =
						match (self.ip.checked_sub(1).map(|ip| &instructions[ip]), call_column)
						{
							(
								Some(Instruction::Call {
									..
								}),
								Some(call_column),
							) => call_column,
							_ => column.clone(),
						};
					self.exec_emit(services, tx, result, &column)?
				}
				Instruction::Append {
					target,
				} => self.exec_append(target, &statement)?,

				Instruction::Query(plan) => {
					let then = match instructions.get(self.ip + 1) {
						Some(Instruction::Emit {
							..
						}) => QueryThen::Emit,
						_ => QueryThen::Push,
					};
					self.suspended = Some(self.exec_query(services, tx, plan, params, then)?);
					continue;
				}
				Instruction::EvalScalar(node) => {
					if let Some(work) = self.exec_eval_scalar(services, tx, node, params)? {
						self.suspended = Some(work);
						continue;
					}
				}

				instruction @ (Instruction::CreateNamespace(_)
				| Instruction::CreateRemoteNamespace(_)
				| Instruction::CreateTable(_)
				| Instruction::CreateRingBuffer(_)
				| Instruction::CreateQueue(_)
				| Instruction::CreateDeferredView(_)
				| Instruction::CreateDeferredWindowedViewGroup(_)
				| Instruction::CreateDurableSubscription(_)
				| Instruction::CreateTransactionalView(_)
				| Instruction::CreateDictionary(_)
				| Instruction::CreateSumType(_)
				| Instruction::CreatePrimaryKey(_)
				| Instruction::CreateColumnProperty(_)
				| Instruction::CreateProcedure(_)
				| Instruction::CreateSeries(_)
				| Instruction::CreateEvent(_)
				| Instruction::CreateSource(_)
				| Instruction::CreateSink(_)
				| Instruction::CreateBinding(_)
				| Instruction::CreateRelationship(_)
				| Instruction::CreateTest(_)
				| Instruction::CreateMigration(_)
				| Instruction::CreateIdentity(_)
				| Instruction::CreateIdentityAttribute(_)
				| Instruction::CreateRole(_)
				| Instruction::CreatePolicy(_)
				| Instruction::CreateAuthentication(_)
				| Instruction::Grant(_)
				| Instruction::Revoke(_)
				| Instruction::AlterTable(_)
				| Instruction::AlterRemoteNamespace(_)
				| Instruction::AlterSequence(_)
				| Instruction::AlterIdentity(_)
				| Instruction::AlterPolicy(_)
				| Instruction::DropNamespace(_)
				| Instruction::DropTable(_)
				| Instruction::DropView(_)
				| Instruction::DropRingBuffer(_)
				| Instruction::DropQueue(_)
				| Instruction::DropSeries(_)
				| Instruction::DropDictionary(_)
				| Instruction::DropSumType(_)
				| Instruction::DropSource(_)
				| Instruction::DropSink(_)
				| Instruction::DropWindowedViewGroup(_)
				| Instruction::DropDurableSubscription(_)
				| Instruction::DropProcedure(_)
				| Instruction::DropHandler(_)
				| Instruction::DropTest(_)
				| Instruction::DropBinding(_)
				| Instruction::DropRelationship(_)
				| Instruction::DropPrimaryKey(_)
				| Instruction::DropIdentity(_)
				| Instruction::DropIdentityAttribute(_)
				| Instruction::DropRole(_)
				| Instruction::DropPolicy(_)
				| Instruction::DropAuthentication(_)
				| Instruction::CreateAuthenticationMethod(_)
				| Instruction::AlterAuthenticationMethod(_)
				| Instruction::DropAuthenticationMethod(_)) => self.exec_ddl_instruction(services, tx, instruction, params)?,

				instruction @ (Instruction::Delete(_)
				| Instruction::DeleteRingBuffer(_)
				| Instruction::DeleteSeries(_)
				| Instruction::Update(_)
				| Instruction::UpdateRingBuffer(_)
				| Instruction::UpdateSeries(_)
				| Instruction::InsertTable(_)
				| Instruction::InsertDictionary(_)
				| Instruction::InsertQueue(_)
				| Instruction::InsertRingBuffer(_)
				| Instruction::InsertSeries(_)) => {
					self.suspended =
						Some(self.exec_dml_instruction(services, tx, instruction, params)?);
					continue;
				}

				Instruction::Dispatch(n) => {
					self.exec_dispatch(services, tx, n, params)?;
					if self.frames.len() != depth {
						return Ok(Step::Entered);
					}
				}
				Instruction::Migrate(n) => {
					self.exec_migrate(services, tx, n)?;
					if self.frames.len() != depth {
						return Ok(Step::Entered);
					}
				}
				Instruction::RollbackMigration(n) => {
					self.exec_rollback_migration(services, tx, n)?;
					if self.frames.len() != depth {
						return Ok(Step::Entered);
					}
				}
				Instruction::AssertBlock(n) => {
					self.exec_assert_block(services, tx, n)?;
					if self.frames.len() != depth {
						return Ok(Step::Entered);
					}
				}
			}

			self.ip += 1;

			if !self.control_flow.is_normal() {
				return Ok(Step::Finished);
			}
		}

		Ok(Step::Finished)
	}
}
