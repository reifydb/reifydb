// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_engine_api::engine::run::RunTransaction;
use reifydb_model::execution::ExecutionResult;
use reifydb_runtime::context::stop::StopSignal;
#[cfg(feature = "column")]
use reifydb_value::error::ValueError;
use reifydb_value::params::Params;
#[cfg(feature = "column")]
use vortex_buffer::ByteBuffer;

#[cfg(feature = "column")]
use crate::vm::volcano::query::io::IoRequest;
use crate::vm::{
	executor::{Executor, Started, units::UnitCursor},
	vm::suspend::Outcome,
	volcano::query::{WaitId, io::IoSlot},
};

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
	pub fn new(executor: Executor, transaction: RunTransaction, rql: &str, params: Params) -> Self {
		Self {
			executor,
			rql: rql.to_string(),
			params: Arc::new(params),
			state: State::Start(transaction),
			io: IoSlot::default(),
		}
	}

	pub fn ended(executor: Executor, result: ExecutionResult) -> Self {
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

fn strip_unnamed_system_columns(outcome: &mut ExecutionResult) {
	if let Err(e) = outcome.strip_unnamed_system_columns() {
		outcome.result_sets.clear();
		outcome.named_system_columns.clear();
		outcome.error = Some(e);
	}
}

#[cfg(test)]
mod tests;
