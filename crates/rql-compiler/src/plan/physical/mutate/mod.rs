// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod delete;
pub mod dispatch;
pub(crate) mod insert;
pub(crate) mod node;
pub(crate) mod update;

use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::{
	logical::{LogicalPlan, tree::QueryTree},
	physical::{Compiler, PhysicalPlan},
};

impl Compiler {
	pub(crate) fn compile_returning_tree<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		returning: Option<Box<QueryTree<'bump>>>,
	) -> Result<Option<Box<PhysicalPlan>>, ValueError> {
		let Some(tree) = returning else {
			return Ok(None);
		};
		let plan = self.compile_tree(rx, *tree)?;
		Ok(Some(Box::new(plan)))
	}

	pub(crate) fn compile_returning_plans<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		returning: Option<Vec<LogicalPlan<'bump>>>,
	) -> Result<Option<Box<PhysicalPlan>>, ValueError> {
		let Some(plans) = returning else {
			return Ok(None);
		};
		let plan = self.compile(rx, plans)?.expect("a returning pipeline always yields a plan");
		Ok(Some(Box::new(plan)))
	}
}
