// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::policy::SessionOp;
use reifydb_runtime::{
	context::{RuntimeContext, clock::Clock, rng::Rng, transaction::TransactionContext},
	version_epoch::VersionEpoch,
};
use reifydb_transaction_api::{
	TransactionId,
	commit::DeferredFlowCommit,
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction},
};
use reifydb_value::{error::ValueError, reifydb_assertions, value::identity::IdentityId};
use tracing::instrument;

use crate::engine::StandardEngine;

impl StandardEngine {
	#[instrument(name = "engine::transaction::begin_command", level = "trace", skip(self))]
	pub fn begin_command(&self, identity: IdentityId) -> Result<CommandTransaction, ValueError> {
		reifydb_assertions! {
			assert!(
				!self.is_read_only(),
				"begin_command called on a read-only engine: writes are permanently disabled after set_read_only(), so any caller reaching this point has bypassed the reject_if_read_only guard (identity={:?})",
				identity
			);
		}
		let id = self.generate_transaction_id();
		let context = self.transaction_context(id, identity);
		let interceptors = self.interceptors.create();
		let multi = self.multi.begin_command(id)?;
		let single = self.single.clone();
		let event_bus = self.event_bus.clone();
		let mut transaction = CommandTransaction::new(multi, single, event_bus, interceptors, context);
		self.equip_command(&mut transaction);
		Ok(transaction)
	}

	fn equip_command(&self, transaction: &mut CommandTransaction) {
		transaction.set_executor(Arc::new(self.executor.clone()));
		transaction.set_dictionary_allocators(self.dictionary_allocators.clone());
		transaction.set_marker_source(self.executor.ioc.clone(), self.executor.runtime_context.clock.clone());
	}

	#[instrument(name = "engine::transaction::begin_deferred_flow_commit", level = "trace", skip(self))]
	pub fn begin_deferred_flow_commit(&self) -> Result<DeferredFlowCommit, ValueError> {
		reifydb_assertions! {
			assert!(
				!self.is_read_only(),
				"begin_deferred_flow_commit called on a read-only engine: writes are permanently disabled after set_read_only(), so any caller reaching this point has bypassed the reject_if_read_only guard"
			);
		}
		let interceptors = self.interceptors.create();
		DeferredFlowCommit::new(
			self.multi.clone(),
			interceptors.post_commit,
			Some((self.executor.ioc.clone(), self.executor.runtime_context.clock.clone())),
		)
	}

	#[instrument(name = "engine::transaction::begin_admin", level = "trace", skip(self))]
	pub fn begin_admin(&self, identity: IdentityId) -> Result<AdminTransaction, ValueError> {
		let id = self.generate_transaction_id();
		let context = self.transaction_context(id, identity);
		let interceptors = self.interceptors.create();
		let multi = self.multi.begin_command(id)?;
		let single = self.single.clone();
		let event_bus = self.event_bus.clone();
		let mut transaction = AdminTransaction::new(multi, single, event_bus, interceptors, context);
		self.equip_admin(&mut transaction);
		Ok(transaction)
	}

	fn equip_admin(&self, transaction: &mut AdminTransaction) {
		transaction.set_executor(Arc::new(self.executor.clone()));
		transaction.set_dictionary_allocators(self.dictionary_allocators.clone());
	}

	#[instrument(name = "engine::transaction::begin_query", level = "trace", skip(self))]
	pub fn begin_query(&self, identity: IdentityId) -> Result<QueryTransaction, ValueError> {
		let id = self.generate_transaction_id();
		let context = self.transaction_context(id, identity);
		let multi = self.multi.begin_query(id)?;
		let single = self.single.clone();
		let mut transaction = QueryTransaction::new(multi, single, context);
		self.equip_query(&mut transaction);
		Ok(transaction)
	}

	pub fn check_session(&self, tx: &mut QueryTransaction, operation: SessionOp) -> Result<(), ValueError> {
		self.executor.check_session(&mut Transaction::Query(tx), operation)
	}

	fn equip_query(&self, transaction: &mut QueryTransaction) {
		transaction.set_executor(Arc::new(self.executor.clone()));
		transaction.set_dictionary_allocators(self.dictionary_allocators.clone());
	}

	pub(crate) fn transaction_context(&self, id: TransactionId, identity: IdentityId) -> Arc<TransactionContext> {
		let runtime = &self.executor.runtime_context;
		Arc::new(TransactionContext::new(
			identity,
			RuntimeContext::builder(runtime.spawner.clone())
				.clock(runtime.clock.clone())
				.rng(runtime.rng.fork(id.as_bytes()))
				.version_epoch(runtime.version_epoch.clone())
				.build(),
		))
	}

	pub fn generate_transaction_id(&self) -> TransactionId {
		let clock = self.clock();
		let rng = self.rng();
		TransactionId::generate(clock, rng)
	}

	pub fn runtime_context(&self) -> &RuntimeContext {
		&self.executor.runtime_context
	}

	pub fn clock(&self) -> &Clock {
		&self.executor.runtime_context.clock
	}

	pub fn rng(&self) -> &Rng {
		&self.executor.runtime_context.rng
	}

	pub fn version_epoch(&self) -> &VersionEpoch {
		&self.executor.runtime_context.version_epoch
	}
}
