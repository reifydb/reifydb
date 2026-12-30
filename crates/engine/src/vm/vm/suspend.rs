// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::result_set::ResultSet;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::{
	exec::{dml::DmlWrite, query::QueryInput},
	instruction::dml::input::DmlInput,
	services::Services,
	vm::Vm,
	volcano::query::WaitId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
	Done,
	Paused(WaitId),
}

impl Outcome {
	pub(crate) fn expect_done(self) {
		if let Outcome::Paused(wait) = self {
			panic!("volcano returned pending {wait:?} without an async shell");
		}
	}
}

pub(crate) enum QueryThen {
	Push,
	RowScalar,
	Emit,
}

pub(crate) enum Suspended {
	Query {
		input: QueryInput,
		then: QueryThen,
	},
	Dml {
		input: DmlInput,
		write: DmlWrite,
	},
}

impl Vm {
	pub(crate) fn continue_suspended(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		mut work: Suspended,
		result: &mut Vec<ResultSet>,
	) -> Result<Option<WaitId>, ValueError> {
		let pending = match &mut work {
			Suspended::Query {
				input,
				..
			} => match input.fill(&mut tx.reborrow()) {
				Ok(pending) => pending,
				Err(error) => {
					self.failed_in_scan = input.failed_in_scan();
					return Err(error);
				}
			},
			Suspended::Dml {
				input,
				..
			} => input.fill(&mut tx.reborrow())?,
		};
		if let Some(wait) = pending {
			self.suspended = Some(work);
			return Ok(Some(wait));
		}
		match work {
			Suspended::Query {
				input,
				then: QueryThen::Emit,
			} => {
				self.finish_query(services, tx, input, QueryThen::Emit, result)?;
				self.ip += 1;
			}
			Suspended::Query {
				input,
				then,
			} => self.finish_query(services, tx, input, then, result)?,
			Suspended::Dml {
				input,
				write,
			} => self.finish_dml(services, tx, input, write)?,
		}
		self.ip += 1;
		Ok(None)
	}
}
