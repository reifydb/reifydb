// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::error::diagnostic::engine::admin_session_required;
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::vm::{services::Services, vm::Vm};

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

impl<'a> Vm<'a> {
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
}
