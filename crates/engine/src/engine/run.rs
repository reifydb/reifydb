// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_core::{execution::ExecutionResult, interface::catalog::policy::SessionOp};
use reifydb_transaction::transaction::{
	Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction,
};
use reifydb_value::{params::Params, reifydb_assertions};

use crate::vm::{
	executor::{Executor, Started, units::UnitCursor},
	vm::suspend::Outcome,
	volcano::query::WaitId,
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
		}
	}

	pub(crate) fn ended(executor: Executor, result: ExecutionResult) -> Self {
		Self {
			executor,
			rql: String::new(),
			params: Arc::new(Params::None),
			state: State::Ended(result),
		}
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
					Started::Units(cursor) => self.drive(transaction, cursor),
					Started::Finished(result) => Step::Done(self.end(transaction, result)),
				}
			}
			State::Running(transaction, cursor) => self.drive(transaction, cursor),
			State::Ended(result) => Step::Done(result),
			State::Finished => panic!("a query run was stepped again after it returned done"),
		}
	}

	pub fn run_to_end(mut self) -> ExecutionResult {
		loop {
			if let Step::Done(result) = self.step() {
				return result;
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
			Err(error) => Step::Done(self.end(transaction, cursor.fail(error))),
		}
	}

	fn end(&self, mut transaction: RunTransaction, mut outcome: ExecutionResult) -> ExecutionResult {
		strip_unnamed_system_columns(&mut outcome);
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
		outcome.frames.clear();
		outcome.named_system_columns.clear();
		outcome.error = Some(e);
	}
}

#[cfg(test)]
mod tests;
