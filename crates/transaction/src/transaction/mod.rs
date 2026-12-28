// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKey, row::layout::RowLayout};
use reifydb_model::{
	common::CommitVersion,
	error::diagnostic::query::stopped,
	execution::ExecutionResult,
	interface::{
		catalog::{object::ObjectId, policy::SessionOp},
		change::{Change, ChangeOrigin, Diff},
	},
	testing::{CapturedEvent, CapturedInvocation},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	value::{datetime::DateTime, identity::IdentityId},
};

use crate::{
	TransactionId,
	accumulator::FlowDiffNeed,
	change::savepoint::CatalogChangesSavepoint,
	counting::Counters,
	multi::transaction::write::WriteSavepoint,
	single::{SingleTransaction, read::SingleReadTransaction, write::SingleWriteTransaction},
	transaction::{
		admin::AdminTransaction, command::CommandTransaction, deny_default::DenyDefault,
		query::QueryTransaction,
	},
};

pub(crate) mod data;
pub(crate) mod flow;
pub(crate) mod interceptors;

pub trait RqlExecutor: Send + Sync {
	fn rql(&self, tx: &mut Transaction<'_>, rql: &str, params: Params) -> ExecutionResult;
}

pub mod admin;
pub mod catalog;
pub mod command;
pub mod deny_default;
pub mod dictionary;
pub mod query;
pub mod read;
pub mod write;

pub struct Savepoint {
	write: WriteSavepoint,
	row_changes_len: usize,
	accumulator_len: usize,
	touched_len: usize,
	flow_diff_need: FlowDiffNeed,
	changes: CatalogChangesSavepoint,
}

pub struct TestTransaction<'a> {
	pub inner: &'a mut AdminTransaction,
	pub baseline: usize,
	pub events: &'a mut Vec<CapturedEvent>,
	pub invocations: &'a mut Vec<CapturedInvocation>,
	pub event_seq: &'a mut u64,
	pub handler_seq: &'a mut u64,
	pub savepoint: Option<Savepoint>,
	pub session_type: SessionOp,
	pub session_deny: DenyDefault,
}

impl<'a> TestTransaction<'a> {
	pub fn new(
		inner: &'a mut AdminTransaction,
		events: &'a mut Vec<CapturedEvent>,
		invocations: &'a mut Vec<CapturedInvocation>,
		event_seq: &'a mut u64,
		handler_seq: &'a mut u64,
		session_type: SessionOp,
		session_deny: DenyDefault,
	) -> Self {
		let baseline = inner.accumulator.len();
		let savepoint = Savepoint {
			write: inner.cmd.as_ref().unwrap().savepoint(),
			row_changes_len: inner.row_changes.len(),
			accumulator_len: inner.accumulator.len(),
			touched_len: inner.accumulator.touched_len(),
			flow_diff_need: inner.accumulator.replace_need(FlowDiffNeed::All),
			changes: inner.changes.savepoint(),
		};
		Self {
			inner,
			baseline,
			events,
			invocations,
			event_seq,
			handler_seq,
			savepoint: Some(savepoint),
			session_type,
			session_deny,
		}
	}

	pub fn restore(&mut self) {
		if let Some(sp) = self.savepoint.take() {
			self.inner.cmd.as_mut().unwrap().restore_savepoint(sp.write);
			self.inner.row_changes.truncate(sp.row_changes_len);
			self.inner.accumulator.truncate(sp.accumulator_len);
			self.inner.accumulator.truncate_touched(sp.touched_len);
			self.inner.accumulator.replace_need(sp.flow_diff_need);
			self.inner.changes.restore_savepoint(sp.changes);
			self.inner.unpoison();
		}
	}

	pub fn reborrow(&mut self) -> TestTransaction<'_> {
		TestTransaction {
			inner: &mut *self.inner,
			baseline: self.baseline,
			events: &mut *self.events,
			invocations: &mut *self.invocations,
			event_seq: &mut *self.event_seq,
			handler_seq: &mut *self.handler_seq,
			savepoint: None,
			session_type: self.session_type,
			session_deny: self.session_deny,
		}
	}

	pub fn accumulator_entries_from(&self) -> &[(ObjectId, Diff)] {
		self.inner.accumulator.entries_from(self.baseline)
	}

	pub fn capture_testing_pre_commit(
		&mut self,
		layouts: &BTreeMap<ObjectId, RowLayout>,
	) -> Result<(), ValueError> {
		let has_source_changes = self
			.inner
			.accumulator
			.entries_from(self.baseline)
			.iter()
			.any(|(id, _)| !matches!(id, ObjectId::View(_)));

		if !has_source_changes {
			return Ok(());
		}

		let carried: Vec<Change> = self
			.inner
			.accumulator
			.take_changes_from(self.baseline, CommitVersion(0), DateTime::default(), layouts)?
			.into_iter()
			.filter(|change| matches!(change.origin, ChangeOrigin::Object(ObjectId::View(_))))
			.collect();

		for change in carried {
			if let ChangeOrigin::Object(id) = change.origin {
				for diff in change.diffs {
					self.inner.accumulator.track(id, diff);
				}
			}
		}

		Ok(())
	}
}

pub enum Transaction<'a> {
	Command(&'a mut CommandTransaction),
	Admin(&'a mut AdminTransaction),
	Query(&'a mut QueryTransaction),
	Test(Box<TestTransaction<'a>>),
}

impl<'a> Transaction<'a> {
	pub fn version(&self) -> CommitVersion {
		match self {
			Transaction::Command(txn) => txn.version(),
			Transaction::Admin(txn) => txn.version(),
			Transaction::Query(txn) => txn.version(),
			Transaction::Test(t) => t.inner.version(),
		}
	}

	pub fn id(&self) -> TransactionId {
		match self {
			Transaction::Command(txn) => txn.id(),
			Transaction::Admin(txn) => txn.id(),
			Transaction::Query(txn) => txn.id(),
			Transaction::Test(t) => t.inner.id(),
		}
	}

	pub fn attach_counters(&mut self, counters: Counters) {
		match self {
			Transaction::Command(txn) => txn.attach_counters(counters),
			Transaction::Admin(txn) => txn.attach_counters(counters),
			Transaction::Query(txn) => txn.attach_counters(counters),
			Transaction::Test(t) => t.inner.attach_counters(counters),
		}
	}

	pub fn detach_counters(&mut self) {
		match self {
			Transaction::Command(txn) => txn.detach_counters(),
			Transaction::Admin(txn) => txn.detach_counters(),
			Transaction::Query(txn) => txn.detach_counters(),
			Transaction::Test(t) => t.inner.detach_counters(),
		}
	}
}

impl<'a> From<&'a mut CommandTransaction> for Transaction<'a> {
	fn from(txn: &'a mut CommandTransaction) -> Self {
		Transaction::Command(txn)
	}
}

impl<'a> From<&'a mut AdminTransaction> for Transaction<'a> {
	fn from(txn: &'a mut AdminTransaction) -> Self {
		Transaction::Admin(txn)
	}
}

impl<'a> From<&'a mut QueryTransaction> for Transaction<'a> {
	fn from(txn: &'a mut QueryTransaction) -> Self {
		Transaction::Query(txn)
	}
}

impl<'a> Transaction<'a> {
	pub fn identity(&self) -> IdentityId {
		self.context().identity.current
	}

	pub fn context(&self) -> &Arc<TransactionContext> {
		match self {
			Transaction::Command(txn) => txn.context(),
			Transaction::Admin(txn) => txn.context(),
			Transaction::Query(txn) => txn.context(),
			Transaction::Test(t) => t.inner.context(),
		}
	}

	pub fn refuse_if_stopped(&self) -> Result<(), ValueError> {
		if self.context().stop.is_stopped() {
			return Err(ValueError(Box::new(stopped())));
		}
		Ok(())
	}

	pub fn start_saving(&self) -> Result<(), ValueError> {
		if !self.context().stop.start_saving() {
			return Err(ValueError(Box::new(stopped())));
		}
		Ok(())
	}

	pub fn start_lasting_save(&self) -> Result<(), ValueError> {
		if !self.context().stop.start_lasting_save() {
			return Err(ValueError(Box::new(stopped())));
		}
		Ok(())
	}

	pub fn set_context(&mut self, context: Arc<TransactionContext>) {
		match self {
			Transaction::Command(txn) => txn.set_context(context),
			Transaction::Admin(txn) => txn.set_context(context),
			Transaction::Query(txn) => txn.set_context(context),
			Transaction::Test(t) => t.inner.set_context(context),
		}
	}

	fn executor_clone(&self) -> Option<Arc<dyn RqlExecutor>> {
		match self {
			Transaction::Command(txn) => txn.executor.clone(),
			Transaction::Admin(txn) => txn.executor.clone(),
			Transaction::Query(txn) => txn.executor.clone(),
			Transaction::Test(t) => t.inner.executor.clone(),
		}
	}

	pub fn rql(&mut self, rql: &str, params: Params) -> ExecutionResult {
		let executor = self.executor_clone().expect("RqlExecutor not set");
		let mut tx = self.reborrow();
		let result = executor.rql(&mut tx, rql, params);
		if let Some(ref e) = result.error {
			self.poison(*e.0.clone());
		}
		result
	}

	fn poison(&mut self, cause: Diagnostic) {
		match self {
			Transaction::Command(txn) => txn.poison(cause),
			Transaction::Admin(txn) => txn.poison(cause),
			Transaction::Query(_) => {}
			Transaction::Test(t) => t.inner.poison(cause),
		}
	}

	pub fn reborrow(&mut self) -> Transaction<'_> {
		match self {
			Transaction::Command(cmd) => Transaction::Command(cmd),
			Transaction::Admin(admin) => Transaction::Admin(admin),
			Transaction::Query(qry) => Transaction::Query(qry),
			Transaction::Test(t) => Transaction::Test(Box::new(TestTransaction {
				inner: t.inner,
				baseline: t.baseline,
				events: t.events,
				invocations: t.invocations,
				event_seq: t.event_seq,
				handler_seq: t.handler_seq,
				savepoint: None,
				session_type: t.session_type,
				session_deny: t.session_deny,
			})),
		}
	}

	pub fn command(self) -> &'a mut CommandTransaction {
		match self {
			Transaction::Command(txn) => txn,
			_ => panic!("Expected Command transaction"),
		}
	}

	pub fn admin(self) -> &'a mut AdminTransaction {
		match self {
			Transaction::Admin(txn) => txn,
			Transaction::Test(t) => t.inner,
			_ => panic!("Expected Admin transaction"),
		}
	}

	pub fn query(self) -> &'a mut QueryTransaction {
		match self {
			Transaction::Query(txn) => txn,
			_ => panic!("Expected Query transaction"),
		}
	}

	pub fn admin_mut(&mut self) -> &mut AdminTransaction {
		match self {
			Transaction::Admin(txn) => txn,
			Transaction::Test(t) => t.inner,
			_ => panic!("Expected Admin transaction"),
		}
	}

	pub fn begin_single_query<'b, I>(&self, keys: I) -> Result<SingleReadTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'b EncodedKey>,
	{
		match self {
			Transaction::Command(txn) => txn.begin_single_query(keys),
			Transaction::Admin(txn) => txn.begin_single_query(keys),
			Transaction::Query(txn) => txn.begin_single_query(keys),
			Transaction::Test(t) => t.inner.begin_single_query(keys),
		}
	}

	pub fn begin_single_command<'b, I>(&self, keys: I) -> Result<SingleWriteTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'b EncodedKey>,
	{
		match self {
			Transaction::Command(txn) => txn.begin_single_command(keys),
			Transaction::Admin(txn) => txn.begin_single_command(keys),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
			Transaction::Test(t) => t.inner.begin_single_command(keys),
		}
	}

	pub fn single(&self) -> &SingleTransaction {
		match self {
			Transaction::Command(txn) => &txn.single,
			Transaction::Admin(txn) => &txn.single,
			Transaction::Query(txn) => &txn.single,
			Transaction::Test(t) => &t.inner.single,
		}
	}
}
