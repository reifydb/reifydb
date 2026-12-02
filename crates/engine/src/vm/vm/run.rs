// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_evaluate::stack::strip_dollar_prefix;
use reifydb_rql::instruction::{Instruction, ScopeType};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::frame::frame::Frame};

use crate::vm::{
	exec::mask::merge::extract_bool_bitvec,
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
				deferred::create_deferred_view, dictionary::create_dictionary, event::create_event,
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
				binding::drop_binding, dictionary::drop_dictionary, handler::drop_handler,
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
			dictionary_insert::insert_dictionary, queue_insert::insert_queue,
			ringbuffer_delete::delete_ringbuffer, ringbuffer_insert::insert_ringbuffer,
			ringbuffer_update::update_ringbuffer, series_delete::delete_series,
			series_insert::insert_series, series_update::update_series, table_delete::delete,
			table_insert::insert_table, table_update::update_table,
		},
	},
	services::Services,
	vm::Vm,
};

impl<'a> Vm<'a> {
	pub(crate) fn run(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		instructions: &[Instruction],
		result: &mut Vec<Frame>,
	) -> Result<(), ValueError> {
		let params = self.params;
		while self.ip < instructions.len() {
			let _ = self.batch_size != 1 && self.check_mask_merge_point()?;

			match &instructions[self.ip] {
				Instruction::Halt => {
					self.finalize_masked_return()?;
					return Ok(());
				}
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
					if self.batch_size != 1 && self.is_masked() {
						let name = strip_dollar_prefix(f.text());
						let value = self.stack.pop()?;
						self.exec_store_var_masked(name, value)?;
					} else if self.batch_size != 1 {
						let name = strip_dollar_prefix(f.text());
						let value = self.stack.pop()?;
						self.symbols.reassign(name.to_string(), value)?;
					} else {
						self.exec_store_var(f)?;
					}
				}
				Instruction::DeclareVar(f) => {
					self.register_enums(services, tx)?;
					self.exec_declare_var(f)?
				}
				Instruction::FieldAccess {
					object,
					field,
				} => self.exec_field_access(object, field)?,

				Instruction::Add => self.exec_add()?,
				Instruction::Sub => self.exec_sub()?,
				Instruction::Mul => self.exec_mul()?,
				Instruction::Div => self.exec_div()?,
				Instruction::Rem => self.exec_rem()?,
				Instruction::Negate => self.exec_negate()?,
				Instruction::LogicNot => self.exec_logic_not()?,

				Instruction::CmpEq => self.exec_cmp_eq()?,
				Instruction::CmpNe => self.exec_cmp_ne()?,
				Instruction::CmpLt => self.exec_cmp_lt()?,
				Instruction::CmpLe => self.exec_cmp_le()?,
				Instruction::CmpGt => self.exec_cmp_gt()?,
				Instruction::CmpGe => self.exec_cmp_ge()?,

				Instruction::LogicAnd => self.exec_logic_and()?,
				Instruction::LogicOr => self.exec_logic_or()?,
				Instruction::LogicXor => self.exec_logic_xor()?,
				Instruction::Between => self.exec_between()?,
				Instruction::InList {
					count,
					negated,
				} => self.exec_in_list(*count, *negated)?,
				Instruction::Cast(target) => self.exec_cast(target)?,

				Instruction::Jump(addr) => {
					if self.batch_size != 1
						&& (!self.mask_stack.is_empty() || !self.loop_mask_stack.is_empty())
					{
						if self.exec_jump_masked(*addr)? {
							continue;
						}
					} else {
						self.exec_jump(*addr)?;
						continue;
					}
				}
				Instruction::JumpIfFalsePop(addr) => {
					if self.batch_size != 1 {
						let is_while_loop = instructions.get(self.ip + 1).is_some_and(|next| {
							matches!(next, Instruction::EnterScope(ScopeType::Loop))
						});

						if is_while_loop
							&& self.loop_mask_stack
								.last()
								.is_none_or(|s| s.loop_end_addr != *addr)
						{
							let var = self.stack.pop()?;
							let bool_bv = extract_bool_bitvec(&var)?;
							let parent = self.effective_mask();
							let candidate = self.intersect_condition(&bool_bv);

							if candidate == parent {
							} else if !candidate.has_true() {
								self.ip = *addr;
								continue;
							} else {
								self.enter_loop_mask(*addr, candidate);
							}
						} else if self.exec_jump_if_false_pop_columnar(*addr)? {
							continue;
						}
					} else if self.exec_jump_if_false_pop(*addr)? {
						continue;
					}
				}
				Instruction::JumpIfTruePop(addr) => {
					if self.batch_size != 1 {
						if self.exec_jump_if_true_pop_columnar(*addr)? {
							continue;
						}
					} else if self.exec_jump_if_true_pop(*addr)? {
						continue;
					}
				}
				Instruction::EnterScope(_) => self.exec_enter_scope(),
				Instruction::ExitScope => self.exec_exit_scope()?,
				Instruction::Break {
					exit_scopes,
					addr,
				} => {
					if self.batch_size != 1 && !self.loop_mask_stack.is_empty() {
						self.exec_break_masked(*exit_scopes, *addr)?;
					} else {
						self.exec_break(*exit_scopes, *addr)?;
					}
					continue;
				}
				Instruction::Continue {
					exit_scopes,
					addr,
				} => {
					if self.batch_size != 1 && !self.loop_mask_stack.is_empty() {
						self.exec_continue_masked(*exit_scopes, *addr)?;
					} else {
						self.exec_continue(*exit_scopes, *addr)?;
					}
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
				}
				Instruction::ReturnValue => {
					if self.batch_size != 1 && self.has_masked_return() {
						let columns = self.pop_as_columns()?;
						self.exec_return_value_masked(columns)?;
					} else {
						self.exec_return_value()?;
						return Ok(());
					}
				}
				Instruction::ReturnVoid => {
					self.exec_return_void();
					return Ok(());
				}
				Instruction::DefineClosure(def) => self.exec_define_closure(def),

				Instruction::Emit => self.exec_emit(services, tx, result)?,
				Instruction::Append {
					target,
				} => self.exec_append(target)?,

				Instruction::Query(plan) => self.exec_query(services, tx, plan, params)?,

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
					let params = self.params;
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
					let params = self.params;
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
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						delete(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::DeleteRingBuffer(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						delete_ringbuffer(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::DeleteSeries(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						delete_series(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::Update(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						update_table(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::UpdateRingBuffer(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						update_ringbuffer(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::UpdateSeries(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						update_series(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::InsertTable(n) => {
					self.exec_dml_with_mut_symbols(services, tx, |s, t, sym, caller| {
						insert_table(s, t, n.clone(), sym, caller)
					})?
				}
				Instruction::InsertDictionary(n) => {
					self.exec_dml_with_mut_symbols(services, tx, |s, t, sym, caller| {
						insert_dictionary(s, t, n.clone(), sym, caller)
					})?
				}
				Instruction::InsertQueue(n) => {
					self.exec_dml_with_mut_symbols(services, tx, |s, t, sym, caller| {
						insert_queue(s, t, n.clone(), sym, caller)
					})?
				}
				Instruction::InsertRingBuffer(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						insert_ringbuffer(s, t, n.clone(), p, sym, caller)
					})?
				}
				Instruction::InsertSeries(n) => {
					self.exec_dml_with_params(services, tx, params, |s, t, p, sym, caller| {
						insert_series(s, t, n.clone(), p, sym, caller)
					})?
				}

				Instruction::Dispatch(n) => self.exec_dispatch(services, tx, n, params)?,
				Instruction::Migrate(n) => self.exec_migrate(services, tx, n)?,
				Instruction::RollbackMigration(n) => self.exec_rollback_migration(services, tx, n)?,
				Instruction::AssertBlock(n) => self.exec_assert_block(services, tx, n)?,
			}

			self.ip += 1;

			if !self.control_flow.is_normal() {
				return Ok(());
			}
		}

		self.finalize_masked_return()?;
		Ok(())
	}
}
