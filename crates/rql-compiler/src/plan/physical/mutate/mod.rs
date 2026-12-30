// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod delete;
pub mod dispatch;
pub(crate) mod insert;
pub(crate) mod update;

use reifydb_rql_plan::{logical::LogicalPlan, physical::PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::{logical::tree::QueryTree, physical::Compiler};

impl Compiler {
	pub(crate) fn compile_returning_tree(
		&mut self,
		rx: &mut Transaction<'_>,
		returning: Option<Box<QueryTree>>,
	) -> Result<Option<Box<PhysicalPlan>>, ValueError> {
		let Some(tree) = returning else {
			return Ok(None);
		};
		let plan = self.compile_tree(rx, *tree)?;
		Ok(Some(Box::new(plan)))
	}

	pub(crate) fn compile_returning_plans(
		&mut self,
		rx: &mut Transaction<'_>,
		returning: Option<Vec<LogicalPlan>>,
	) -> Result<Option<Box<PhysicalPlan>>, ValueError> {
		let Some(plans) = returning else {
			return Ok(None);
		};
		let plan = self.compile(rx, plans)?.expect("a returning pipeline always yields a plan");
		Ok(Some(Box::new(plan)))
	}
}
