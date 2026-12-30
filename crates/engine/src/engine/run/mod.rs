// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_model::{execution::ExecutionResult, interface::catalog::policy::SessionOp};
use reifydb_runtime::context::stop::StopSignal;
use reifydb_transaction_api::transaction::{
	Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction,
};
use reifydb_value::{error::ValueError, params::Params, reifydb_assertions};
#[cfg(feature = "column")]
use vortex_buffer::ByteBuffer;

#[cfg(feature = "column")]
use crate::vm::volcano::query::io::IoRequest;
use crate::vm::{
	executor::{Executor, Started, units::UnitCursor},
	vm::suspend::Outcome,
	volcano::query::{WaitId, io::IoSlot},
};

pub(crate) enum RunTransaction {
	Query(QueryTransaction),
	Command(CommandTransaction),
	Admin(AdminTransaction),
}

impl RunTransaction {
	fn borrow(&mut self) -> Transaction<'_> {
		match self {
			RunTransaction::Query(txn) => Transaction::Query(txn),
			RunTransaction::Command(txn) => Transaction::Command(txn),
			RunTransaction::Admin(txn) => Transaction::Admin(txn),
		}
	}

	fn operation(&self) -> SessionOp {
		match self {
			RunTransaction::Query(_) => SessionOp::Query,
			RunTransaction::Command(_) => SessionOp::Command,
			RunTransaction::Admin(_) => SessionOp::Admin,
		}
	}

	fn start_end(&mut self) -> Result<(), ValueError> {
		match self {
			RunTransaction::Query(_) => self.borrow().refuse_if_stopped(),
			RunTransaction::Command(_) | RunTransaction::Admin(_) => self.borrow().start_saving(),
		}
	}

	fn finish(&mut self, outcome: &mut ExecutionResult, rql: &str) {
		let committed = match self {
			RunTransaction::Query(_) => {
				attach_rql(outcome, rql);
				return;
			}
			RunTransaction::Command(txn) => outcome.is_ok().then(|| txn.commit()),
			RunTransaction::Admin(txn) => outcome.is_ok().then(|| txn.commit()),
		};
		if let Some(Err(mut e)) = committed {
			e.with_rql(rql.to_string());
			outcome.error = Some(e);
		}
		annotate_rql(outcome, rql);
	}
}

pub enum Step {
	Wait(WaitId),
	Done(ExecutionResult),
}

pub struct QueryRun {
	executor: Executor,
	rql: String,
	params: Arc<Params>,
	state: State,
	io: IoSlot,
}

enum State {
	Start(RunTransaction),
	Running(RunTransaction, UnitCursor),
	Ended(ExecutionResult),
	Finished,
}

impl QueryRun {
	pub(crate) fn new(executor: Executor, transaction: RunTransaction, rql: &str, params: Params) -> Self {
		Self {
			executor,
			rql: rql.to_string(),
			params: Arc::new(params),
			state: State::Start(transaction),
			io: IoSlot::default(),
		}
	}

	pub(crate) fn ended(executor: Executor, result: ExecutionResult) -> Self {
		Self {
			executor,
			rql: String::new(),
			params: Arc::new(Params::None),
			state: State::Ended(result),
			io: IoSlot::default(),
		}
	}

	pub fn with_stop(mut self, stop: StopSignal) -> Self {
		if let State::Start(transaction) = &mut self.state {
			let mut transaction = transaction.borrow();
			let context = transaction.context().with_stop(stop);
			transaction.set_context(context);
		}
		self
	}

	pub fn step(&mut self) -> Step {
		match mem::replace(&mut self.state, State::Finished) {
			State::Start(mut transaction) => {
				let operation = transaction.operation();
				let started = self.executor.start(
					&mut transaction.borrow(),
					&self.rql,
					Arc::clone(&self.params),
					Some(operation),
				);
				match started {
					Started::Units(cursor) => {
						self.drive(transaction, cursor.with_io(self.io.clone()))
					}
					Started::Finished(result) => Step::Done(self.end(transaction, result)),
				}
			}
			State::Running(transaction, cursor) => self.drive(transaction, cursor),
			State::Ended(result) => Step::Done(result),
			State::Finished => panic!("a query run was stepped again after it returned done"),
		}
	}

	#[cfg(feature = "column")]
	pub fn requests(&self) -> Vec<(WaitId, IoRequest)> {
		self.io.requests()
	}

	#[cfg(feature = "column")]
	pub fn complete(&self, id: WaitId, result: Result<ByteBuffer, ValueError>) {
		self.io.complete(id, result);
	}

	pub(crate) fn read_requests(&self) {
		#[cfg(feature = "column")]
		for (id, request) in self.requests() {
			self.complete(id, request.read());
		}
	}

	pub fn run_to_end(mut self) -> ExecutionResult {
		loop {
			match self.step() {
				Step::Wait(_) => self.read_requests(),
				Step::Done(result) => return result,
			}
		}
	}

	fn drive(&mut self, mut transaction: RunTransaction, mut cursor: UnitCursor) -> Step {
		match cursor.step(self.executor.services(), &mut transaction.borrow()) {
			Ok(Outcome::Paused(wait)) => {
				self.state = State::Running(transaction, cursor);
				Step::Wait(wait)
			}
			Ok(Outcome::Done) => Step::Done(self.end(transaction, cursor.finish())),
			Err(error) => {
				let identity = transaction.borrow().identity();
				Step::Done(self.end(transaction, cursor.fail(error, identity)))
			}
		}
	}

	fn end(&self, mut transaction: RunTransaction, mut outcome: ExecutionResult) -> ExecutionResult {
		strip_unnamed_system_columns(&mut outcome);
		if outcome.is_ok()
			&& let Err(stopped) = transaction.start_end()
		{
			outcome = ExecutionResult::from_error(stopped);
		}
		transaction.finish(&mut outcome, &self.rql);
		outcome
	}
}

fn annotate_rql(outcome: &mut ExecutionResult, rql: &str) {
	attach_rql(outcome, rql);
	reifydb_assertions! {
		let annotated = outcome.error.as_ref().map(|e| e.rql.is_some());
		assert!(
			annotated != Some(false),
			"annotate_rql is the single catch-all that attaches the originating query to every error leaving admin_as/command_as; an error reaching the user with rql=None (annotated={:?}) would render a diagnostic with no source query, defeating user-facing error reporting",
			annotated
		);
	}
}

fn attach_rql(outcome: &mut ExecutionResult, rql: &str) {
	if let Some(ref mut error) = outcome.error {
		error.with_rql(rql.to_string());
	}
}

fn strip_unnamed_system_columns(outcome: &mut ExecutionResult) {
	if let Err(e) = outcome.strip_unnamed_system_columns() {
		outcome.result_sets.clear();
		outcome.named_system_columns.clear();
		outcome.error = Some(e);
	}
}

#[cfg(test)]
mod tests;
