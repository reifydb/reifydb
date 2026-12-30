// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{error::diagnostic::engine::admin_session_required, internal_error};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, params::Params};

use crate::vm::{
	instruction::ddl::{
		alter::{
			authentication_method::alter_authentication_method, identity::alter_identity,
			policy::alter_policy, remote_namespace::alter_remote_namespace, sequence::alter_table_sequence,
			table::execute_alter_table,
		},
		create::{
			authentication::create_authentication, authentication_method::create_authentication_method,
			binding::create_binding, deferred::create_deferred_view, dictionary::create_dictionary,
			durable_subscription::create_durable_subscription, event::create_event,
			identity::create_identity, identity_attribute::create_identity_attribute,
			migration::create_migration, namespace::create_namespace, policy::create_policy,
			primary_key::create_primary_key, procedure::create_procedure, property::create_column_property,
			queue::create_queue, relationship::create_relationship,
			remote_namespace::create_remote_namespace, ringbuffer::create_ringbuffer, role::create_role,
			series::create_series, sink::create_sink, source::create_source, sumtype::create_sumtype,
			table::create_table, test::create_test, transactional::create_transactional_view,
			windowed_view_group::create_deferred_windowed_view_group,
		},
		drop::{
			authentication::drop_authentication,
			authentication_method::drop_authentication_method,
			binding::drop_binding,
			dictionary::drop_dictionary,
			durable_subscription::drop_durable_subscription,
			handler::drop_handler,
			identity::drop_identity,
			identity_attribute::drop_identity_attribute,
			namespace::drop_namespace,
			policy::drop_policy,
			primary_key::drop_primary_key,
			procedure::drop_procedure,
			queue::drop_queue,
			relationship::drop_relationship,
			ringbuffer::drop_ringbuffer,
			role::drop_role,
			series::drop_series,
			sink::drop_sink,
			source::drop_source,
			sumtype::drop_sumtype,
			table::drop_table,
			test::drop_test,
			view::{drop_view, refuse_subscription_queue},
			windowed_view_group::drop_windowed_view_group,
		},
		grant::grant,
		revoke::revoke,
	},
	services::Services,
	vm::Vm,
};

pub(crate) fn require_admin_txn<'a>(tx: &'a mut Transaction<'_>) -> Result<&'a mut AdminTransaction, ValueError> {
	let admin = find_admin_transaction(tx);
	admin.ok_or_else(ddl_requires_admin_txn)
}

fn find_admin_transaction<'a>(tx: &'a mut Transaction<'_>) -> Option<&'a mut AdminTransaction> {
	match tx {
		Transaction::Admin(admin) => Some(admin),
		Transaction::Test(test) => Some(&mut *test.inner),
		_ => None,
	}
}

pub(crate) fn ddl_requires_admin_txn() -> ValueError {
	ValueError(Box::new(admin_session_required("DDL operations require an admin transaction")))
}

fn refuse_system_object(
	services: &Services,
	txn: &mut AdminTransaction,
	namespace: &str,
	name: &Fragment,
) -> Result<(), ValueError> {
	let mut txn = Transaction::Admin(txn);
	match services.catalog.find_namespace_by_name(&mut txn, namespace)? {
		Some(found) => services.catalog.reject_system_namespace(&mut txn, found.id(), name),
		None => Ok(()),
	}
}

impl Vm {
	pub(crate) fn exec_ddl<F>(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		handler: F,
	) -> Result<(), ValueError>
	where
		F: FnOnce(&Services, &mut AdminTransaction) -> Result<Variable, ValueError>,
	{
		let txn = require_admin_txn(tx)?;
		let result = handler(services, txn)?;
		self.stack.push(result);
		Ok(())
	}

	fn exec_ddl_on<F>(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		namespace: &str,
		name: &Fragment,
		handler: F,
	) -> Result<(), ValueError>
	where
		F: FnOnce(&Services, &mut AdminTransaction) -> Result<Variable, ValueError>,
	{
		self.exec_ddl(services, tx, |s, t| {
			refuse_system_object(s, t, namespace, name)?;
			handler(s, t)
		})
	}

	pub(crate) fn exec_ddl_with_symbols<F>(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		handler: F,
	) -> Result<(), ValueError>
	where
		F: FnOnce(&Arc<Services>, &mut AdminTransaction, &SymbolTable) -> Result<Variable, ValueError>,
	{
		let txn = require_admin_txn(tx)?;
		let result = handler(services, txn, &self.symbols)?;
		self.stack.push(result);
		Ok(())
	}

	pub(crate) fn exec_ddl_instruction(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		instruction: &Instruction,
		params: &Params,
	) -> Result<(), ValueError> {
		match instruction {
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
				self.exec_ddl(services, tx, |s, t| create_authentication(s, t, n.clone(), params))?
			}
			Instruction::Grant(n) => self.exec_ddl(services, tx, |s, t| grant(s, t, n.clone()))?,
			Instruction::Revoke(n) => self.exec_ddl(services, tx, |s, t| revoke(s, t, n.clone()))?,

			Instruction::AlterTable(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.table, |s, t| {
					execute_alter_table(s, t, n.clone())
				})?
			}
			Instruction::AlterRemoteNamespace(n) => {
				self.exec_ddl_on(services, tx, n.namespace.text(), &n.namespace, |s, t| {
					alter_remote_namespace(s, t, n.clone())
				})?
			}
			Instruction::AlterSequence(n) => self.exec_ddl_on(
				services,
				tx,
				n.sequence.namespace().name(),
				n.sequence.identifier(),
				|s, t| alter_table_sequence(s, t, n.clone()),
			)?,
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
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.table_name, |s, t| {
					drop_table(s, t, n.clone())
				})?
			}
			Instruction::DropView(n) => self.exec_ddl(services, tx, |s, t| {
				refuse_subscription_queue(s, t, n)?;
				refuse_system_object(s, t, n.namespace_name.text(), &n.view_name)?;
				drop_view(s, t, n.clone())
			})?,
			Instruction::DropRingBuffer(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.ringbuffer_name, |s, t| {
					drop_ringbuffer(s, t, n.clone())
				})?
			}
			Instruction::DropQueue(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.queue_name, |s, t| {
					drop_queue(s, t, n.clone())
				})?
			}
			Instruction::DropSeries(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.series_name, |s, t| {
					drop_series(s, t, n.clone())
				})?
			}
			Instruction::DropDictionary(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.dictionary_name, |s, t| {
					drop_dictionary(s, t, n.clone())
				})?
			}
			Instruction::DropSumType(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.sumtype_name, |s, t| {
					drop_sumtype(s, t, n.clone())
				})?
			}
			Instruction::DropSource(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.name, |s, t| {
					drop_source(s, t, n.clone())
				})?
			}
			Instruction::DropSink(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.name, |s, t| {
					drop_sink(s, t, n.clone())
				})?
			}
			Instruction::DropWindowedViewGroup(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.group, |s, t| {
					drop_windowed_view_group(s, t, n.clone())
				})?
			}
			Instruction::DropDurableSubscription(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.subscription, |s, t| {
					drop_durable_subscription(s, t, n.clone())
				})?
			}
			Instruction::DropProcedure(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.procedure_name, |s, t| {
					drop_procedure(s, t, n.clone())
				})?
			}
			Instruction::DropHandler(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.handler_name, |s, t| {
					drop_handler(s, t, n.clone())
				})?
			}
			Instruction::DropTest(n) => {
				self.exec_ddl_on(services, tx, n.namespace_name.text(), &n.test_name, |s, t| {
					drop_test(s, t, n.clone())
				})?
			}
			Instruction::DropBinding(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.name, |s, t| {
					drop_binding(s, t, n.clone())
				})?
			}
			Instruction::DropRelationship(n) => self.exec_ddl(services, tx, |s, t| {
				s.catalog.reject_system_namespace(&mut Transaction::Admin(t), n.namespace, &n.name)?;
				drop_relationship(s, t, n.clone())
			})?,
			Instruction::DropPrimaryKey(n) => {
				self.exec_ddl_on(services, tx, n.namespace.name(), &n.table, |s, t| {
					drop_primary_key(s, t, n.clone())
				})?
			}
			Instruction::DropIdentity(n) => {
				self.exec_ddl(services, tx, |s, t| drop_identity(s, t, n.clone()))?
			}
			Instruction::DropIdentityAttribute(n) => {
				self.exec_ddl(services, tx, |s, t| drop_identity_attribute(s, t, n.clone()))?
			}
			Instruction::DropRole(n) => self.exec_ddl(services, tx, |s, t| drop_role(s, t, n.clone()))?,
			Instruction::DropPolicy(n) => {
				self.exec_ddl(services, tx, |s, t| drop_policy(s, t, n.clone()))?
			}
			Instruction::DropAuthentication(n) => {
				self.exec_ddl(services, tx, |s, t| drop_authentication(s, t, n.clone()))?
			}
			Instruction::CreateAuthenticationMethod(n) => {
				self.exec_ddl(services, tx, |s, t| create_authentication_method(s, t, n.clone()))?
			}
			Instruction::AlterAuthenticationMethod(n) => {
				self.exec_ddl(services, tx, |s, t| alter_authentication_method(s, t, n.clone()))?
			}
			Instruction::DropAuthenticationMethod(n) => {
				self.exec_ddl(services, tx, |s, t| drop_authentication_method(s, t, n.clone()))?
			}
			_ => return Err(internal_error!("Instruction is not a DDL instruction")),
		}
		Ok(())
	}
}
