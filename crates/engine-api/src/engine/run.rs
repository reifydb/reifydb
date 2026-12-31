// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, execution::ExecutionResult, interface::catalog::policy::SessionOp};
use reifydb_transaction_api::transaction::{
	Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction,
};
use reifydb_value::{error::ValueError, reifydb_assertions};

pub enum RunTransaction {
	Query(QueryTransaction),
	Command(CommandTransaction),
	Admin(AdminTransaction),
}

impl RunTransaction {
	pub fn borrow(&mut self) -> Transaction<'_> {
		match self {
			RunTransaction::Query(txn) => Transaction::Query(txn),
			RunTransaction::Command(txn) => Transaction::Command(txn),
			RunTransaction::Admin(txn) => Transaction::Admin(txn),
		}
	}

	pub fn operation(&self) -> SessionOp {
		match self {
			RunTransaction::Query(_) => SessionOp::Query,
			RunTransaction::Command(_) => SessionOp::Command,
			RunTransaction::Admin(_) => SessionOp::Admin,
		}
	}

	pub fn start_end(&mut self) -> Result<(), ValueError> {
		match self {
			RunTransaction::Query(_) => self.borrow().refuse_if_stopped(),
			RunTransaction::Command(_) | RunTransaction::Admin(_) => self.borrow().start_saving(),
		}
	}

	pub fn finish(&mut self, outcome: &mut ExecutionResult, rql: &str) {
		let committed = match self {
			RunTransaction::Query(_) => None,
			RunTransaction::Command(txn) => outcome.is_ok().then(|| txn.commit()),
			RunTransaction::Admin(txn) => outcome.is_ok().then(|| txn.commit()),
		};
		let progress = match self {
			RunTransaction::Query(txn) => txn.commit_progress(),
			RunTransaction::Command(txn) => txn.multi.commit_progress(),
			RunTransaction::Admin(txn) => txn.multi.commit_progress(),
		}
		.unwrap_or_else(|err| panic!("commit progress failed to read after the transaction finished: {err}"));
		outcome.metrics.written_version = progress.written;
		outcome.metrics.durable_version = progress.durable;
		match committed {
			Some(Ok(CommitVersion(0))) => {}
			Some(Ok(version)) => outcome.metrics.commit_version = Some(version),
			Some(Err(mut e)) => {
				e.with_rql(rql.to_string());
				outcome.error = Some(e);
			}
			None => {}
		}
		annotate_rql(outcome, rql);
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
