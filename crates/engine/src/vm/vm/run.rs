// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::frame::Frame;
use reifydb_core::internal_error;
use reifydb_rql::instruction::Instruction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::{
	exec::dml::DmlWrite,
	instruction::{
		ddl::{
			alter::{
				authentication_method::alter_authentication_method, identity::alter_identity,
				policy::alter_policy, remote_namespace::alter_remote_namespace,
				sequence::alter_table_sequence, table::execute_alter_table,
			},
			create::{
				authentication::create_authentication,
				authentication_method::create_authentication_method, binding::create_binding,
				deferred::create_deferred_view, dictionary::create_dictionary,
				durable_subscription::create_durable_subscription, event::create_event,
				identity::create_identity, identity_attribute::create_identity_attribute,
				migration::create_migration, namespace::create_namespace, policy::create_policy,
				primary_key::create_primary_key, procedure::create_procedure,
				property::create_column_property, queue::create_queue,
				relationship::create_relationship, remote_namespace::create_remote_namespace,
				ringbuffer::create_ringbuffer, role::create_role, series::create_series,
				sink::create_sink, source::create_source, sumtype::create_sumtype, table::create_table,
				test::create_test, transactional::create_transactional_view,
				windowed_view_group::create_deferred_windowed_view_group,
			},
			drop::{
				authentication::drop_authentication, authentication_method::drop_authentication_method,
				binding::drop_binding, dictionary::drop_dictionary,
				durable_subscription::drop_durable_subscription, handler::drop_handler,
				identity::drop_identity, identity_attribute::drop_identity_attribute,
				namespace::drop_namespace, policy::drop_policy, procedure::drop_procedure,
				queue::drop_queue, relationship::drop_relationship, ringbuffer::drop_ringbuffer,
				role::drop_role, series::drop_series, sink::drop_sink, source::drop_source,
				sumtype::drop_sumtype, table::drop_table, test::drop_test, view::drop_view,
				windowed_view_group::drop_windowed_view_group,
			},
			grant::grant,
			revoke::revoke,
		},
		dml::{
			dictionary_insert::prepare_insert_dictionary, queue_insert::prepare_insert_queue,
			ringbuffer_delete::prepare_delete_ringbuffer, ringbuffer_insert::prepare_insert_ringbuffer,
			ringbuffer_update::prepare_update_ringbuffer, series_delete::prepare_delete_series,
			series_insert::prepare_insert_series, series_update::prepare_update_series,
			table_delete::prepare_delete_table, table_insert::prepare_insert_table,
			table_update::prepare_update_table,
		},
	},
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
		result: &mut Vec<Frame>,
	) -> Result<Outcome, ValueError> {
		let base = self.frames.len();
		self.push_base_frame(Arc::clone(instructions));
		self.drive(services, tx, base, result)
	}

	pub(crate) fn resume(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<Frame>,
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
		result: &mut Vec<Frame>,
	) -> Result<Outcome, ValueError> {
		let outcome = self.run_frames(services, tx, base, result);
		match &outcome {
			Ok(Outcome::Paused(_)) => return outcome,
			Ok(Outcome::Done) => {}
			Err(error) => self.unwind_call_frames(tx, base + 1, error),
		}
		self.frames.truncate(base);
		outcome
	}

	fn run_frames(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		base: usize,
		result: &mut Vec<Frame>,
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
		result: &mut Vec<Frame>,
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
		result: &mut Vec<Frame>,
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
		result: &mut Vec<Frame>,
	) -> Result<Step, ValueError> {
		let params = Arc::clone(self.params());
		let params = params.as_ref();
		let statement = tx.context().statement;
		let depth = self.frames.len();
		while self.ip < instructions.len() {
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

				Instruction::DefineFunction(node) => self.exec_define_function(node),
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

				Instruction::CreateNamespace(n) => {
					self.exec_ddl(services, tx, |s, t| create_namespace(s, t, n.clone()))?
				}
				Instruction::CreateRemoteNamespace(n) => {
					self.exec_ddl(services, tx, |s, t| create_remote_namespace(s, t, n.clone()))?
				}
				Instruction::CreateTable(n) => {
					self.exec_ddl(services, tx, |s, t| create_table(s, t, n.clone()))?
				}
				Instruction::CreateRingBuffer(n) => {
					self.exec_ddl(services, tx, |s, t| create_ringbuffer(s, t, n.clone()))?
				}
				Instruction::CreateQueue(n) => {
					self.exec_ddl(services, tx, |s, t| create_queue(s, t, n.clone()))?
				}
				Instruction::CreateDeferredView(n) => {
					self.exec_ddl_with_symbols(services, tx, |s, t, sym| {
						create_deferred_view(s, t, sym, n.clone())
					})?
				}
				Instruction::CreateDeferredWindowedViewGroup(n) => {
					self.exec_ddl_with_symbols(services, tx, |s, t, sym| {
						create_deferred_windowed_view_group(s, t, sym, n.clone())
					})?
				}
				Instruction::CreateDurableSubscription(n) => {
					self.exec_ddl_with_symbols(services, tx, |s, t, sym| {
						create_durable_subscription(s, t, sym, n.clone())
					})?
				}
				Instruction::CreateTransactionalView(n) => {
					self.exec_ddl_with_symbols(services, tx, |s, t, sym| {
						create_transactional_view(s, t, sym, n.clone())
					})?
				}
				Instruction::CreateDictionary(n) => {
					self.exec_ddl(services, tx, |s, t| create_dictionary(s, t, n.clone()))?
				}
				Instruction::CreateSumType(n) => {
					self.exec_ddl(services, tx, |s, t| create_sumtype(s, t, n.clone()))?
				}
				Instruction::CreatePrimaryKey(n) => {
					self.exec_ddl(services, tx, |s, t| create_primary_key(s, t, n.clone()))?
				}
				Instruction::CreateColumnProperty(n) => {
					self.exec_ddl(services, tx, |s, t| create_column_property(s, t, n.clone()))?
				}
				Instruction::CreateProcedure(n) => {
					self.exec_ddl(services, tx, |s, t| create_procedure(s, t, n.clone()))?
				}
				Instruction::CreateSeries(n) => {
					self.exec_ddl(services, tx, |s, t| create_series(s, t, n.clone()))?
				}
				Instruction::CreateEvent(n) => {
					self.exec_ddl(services, tx, |s, t| create_event(s, t, n.clone()))?
				}
				Instruction::CreateSource(n) => {
					self.exec_ddl(services, tx, |s, t| create_source(s, t, n.clone()))?
				}
				Instruction::CreateSink(n) => {
					self.exec_ddl(services, tx, |s, t| create_sink(s, t, n.clone()))?
				}
				Instruction::CreateBinding(n) => {
					self.exec_ddl(services, tx, |s, t| create_binding(s, t, n.clone()))?
				}
				Instruction::CreateRelationship(n) => {
					self.exec_ddl(services, tx, |s, t| create_relationship(s, t, n.clone()))?
				}
				Instruction::CreateTest(n) => {
					self.exec_ddl(services, tx, |s, t| create_test(s, t, n.clone()))?
				}
				Instruction::CreateMigration(n) => {
					self.exec_ddl(services, tx, |s, t| create_migration(s, t, n.clone()))?
				}
				Instruction::CreateIdentity(n) => {
					self.exec_ddl(services, tx, |s, t| create_identity(s, t, n.clone(), params))?
				}
				Instruction::CreateIdentityAttribute(n) => {
					self.exec_ddl(services, tx, |s, t| create_identity_attribute(s, t, n.clone()))?
				}
				Instruction::CreateRole(n) => {
					self.exec_ddl(services, tx, |s, t| create_role(s, t, n.clone()))?
				}
				Instruction::CreatePolicy(n) => {
					self.exec_ddl(services, tx, |s, t| create_policy(s, t, n.clone()))?
				}
				Instruction::CreateAuthentication(n) => {
					self.exec_ddl(services, tx, |s, t| create_authentication(s, t, n.clone()))?
				}
				Instruction::Grant(n) => self.exec_ddl(services, tx, |s, t| grant(s, t, n.clone()))?,
				Instruction::Revoke(n) => {
					self.exec_ddl(services, tx, |s, t| revoke(s, t, n.clone()))?
				}

				Instruction::AlterTable(n) => {
					self.exec_ddl(services, tx, |s, t| execute_alter_table(s, t, n.clone()))?
				}
				Instruction::AlterRemoteNamespace(n) => {
					self.exec_ddl(services, tx, |s, t| alter_remote_namespace(s, t, n.clone()))?
				}
				Instruction::AlterSequence(n) => {
					self.exec_ddl(services, tx, |s, t| alter_table_sequence(s, t, n.clone()))?
				}
				Instruction::AlterIdentity(n) => {
					self.exec_ddl(services, tx, |s, t| alter_identity(s, t, n.clone(), params))?
				}
				Instruction::AlterPolicy(n) => {
					self.exec_ddl(services, tx, |s, t| alter_policy(s, t, n.clone()))?
				}

				Instruction::DropNamespace(n) => {
					self.exec_ddl(services, tx, |s, t| drop_namespace(s, t, n.clone()))?
				}
				Instruction::DropTable(n) => {
					self.exec_ddl(services, tx, |s, t| drop_table(s, t, n.clone()))?
				}
				Instruction::DropView(n) => {
					self.exec_ddl(services, tx, |s, t| drop_view(s, t, n.clone()))?
				}
				Instruction::DropRingBuffer(n) => {
					self.exec_ddl(services, tx, |s, t| drop_ringbuffer(s, t, n.clone()))?
				}
				Instruction::DropQueue(n) => {
					self.exec_ddl(services, tx, |s, t| drop_queue(s, t, n.clone()))?
				}
				Instruction::DropSeries(n) => {
					self.exec_ddl(services, tx, |s, t| drop_series(s, t, n.clone()))?
				}
				Instruction::DropDictionary(n) => {
					self.exec_ddl(services, tx, |s, t| drop_dictionary(s, t, n.clone()))?
				}
				Instruction::DropSumType(n) => {
					self.exec_ddl(services, tx, |s, t| drop_sumtype(s, t, n.clone()))?
				}
				Instruction::DropSource(n) => {
					self.exec_ddl(services, tx, |s, t| drop_source(s, t, n.clone()))?
				}
				Instruction::DropSink(n) => {
					self.exec_ddl(services, tx, |s, t| drop_sink(s, t, n.clone()))?
				}
				Instruction::DropWindowedViewGroup(n) => {
					self.exec_ddl(services, tx, |s, t| drop_windowed_view_group(s, t, n.clone()))?
				}
				Instruction::DropDurableSubscription(n) => {
					self.exec_ddl(services, tx, |s, t| drop_durable_subscription(s, t, n.clone()))?
				}
				Instruction::DropProcedure(n) => {
					self.exec_ddl(services, tx, |s, t| drop_procedure(s, t, n.clone()))?
				}
				Instruction::DropHandler(n) => {
					self.exec_ddl(services, tx, |s, t| drop_handler(s, t, n.clone()))?
				}
				Instruction::DropTest(n) => {
					self.exec_ddl(services, tx, |s, t| drop_test(s, t, n.clone()))?
				}
				Instruction::DropBinding(n) => {
					self.exec_ddl(services, tx, |s, t| drop_binding(s, t, n.clone()))?
				}
				Instruction::DropRelationship(n) => {
					self.exec_ddl(services, tx, |s, t| drop_relationship(s, t, n.clone()))?
				}
				Instruction::DropIdentity(n) => {
					self.exec_ddl(services, tx, |s, t| drop_identity(s, t, n.clone()))?
				}
				Instruction::DropIdentityAttribute(n) => {
					self.exec_ddl(services, tx, |s, t| drop_identity_attribute(s, t, n.clone()))?
				}
				Instruction::DropRole(n) => {
					self.exec_ddl(services, tx, |s, t| drop_role(s, t, n.clone()))?
				}
				Instruction::DropPolicy(n) => {
					self.exec_ddl(services, tx, |s, t| drop_policy(s, t, n.clone()))?
				}
				Instruction::DropAuthentication(n) => {
					self.exec_ddl(services, tx, |s, t| drop_authentication(s, t, n.clone()))?
				}
				Instruction::CreateAuthenticationMethod(n) => self
					.exec_ddl(services, tx, |s, t| create_authentication_method(s, t, n.clone()))?,
				Instruction::AlterAuthenticationMethod(n) => self
					.exec_ddl(services, tx, |s, t| alter_authentication_method(s, t, n.clone()))?,
				Instruction::DropAuthenticationMethod(n) => {
					self.exec_ddl(services, tx, |s, t| drop_authentication_method(s, t, n.clone()))?
				}

				Instruction::Delete(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_delete_table(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::TableDelete(write)))
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::DeleteRingBuffer(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_delete_ringbuffer(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| {
								(input, DmlWrite::RingBufferDelete(write))
							})
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::DeleteSeries(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_delete_series(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::SeriesDelete(write)))
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::Update(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_update_table(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::TableUpdate(write)))
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::UpdateRingBuffer(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_update_ringbuffer(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| {
								(input, DmlWrite::RingBufferUpdate(write))
							})
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::UpdateSeries(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_update_series(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::SeriesUpdate(write)))
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::InsertTable(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_insert_table(s, t, n.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::TableInsert(write)))
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::InsertDictionary(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_insert_dictionary(s, t, n.clone(), sym, caller).map(
							|(input, write)| (input, DmlWrite::DictionaryInsert(write)),
						)
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::InsertQueue(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_insert_queue(s, t, n.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::QueueInsert(write)))
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::InsertRingBuffer(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_insert_ringbuffer(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| {
								(input, DmlWrite::RingBufferInsert(write))
							})
					})?;
					self.suspended = Some(work);
					continue;
				}
				Instruction::InsertSeries(n) => {
					let work = self.exec_dml(services, tx, |s, t, sym, caller| {
						prepare_insert_series(s, t, n.clone(), params.clone(), sym, caller)
							.map(|(input, write)| (input, DmlWrite::SeriesInsert(write)))
					})?;
					self.suspended = Some(work);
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
