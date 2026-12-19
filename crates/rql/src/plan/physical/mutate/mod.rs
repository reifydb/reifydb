// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod delete;
pub mod dispatch;
pub(crate) mod insert;
pub(crate) mod node;
pub(crate) mod update;

use bumpalo::collections::Vec as BumpVec;
use reifydb_rql_frontend::bump::BumpBox;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::{
	logical::{LogicalPlan, tree::QueryTree},
	physical::{Compiler, PhysicalPlan},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_returning_tree(
		&mut self,
		rx: &mut Transaction<'_>,
		returning: Option<BumpBox<'bump, QueryTree<'bump>>>,
	) -> Result<Option<BumpBox<'bump, PhysicalPlan<'bump>>>, ValueError> {
		let Some(tree) = returning else {
			return Ok(None);
		};
		let plan = self.compile_tree(rx, BumpBox::into_inner(tree))?;
		Ok(Some(self.bump_box(plan)))
	}

	pub(crate) fn compile_returning_plans(
		&mut self,
		rx: &mut Transaction<'_>,
		returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
	) -> Result<Option<BumpBox<'bump, PhysicalPlan<'bump>>>, ValueError> {
		let Some(plans) = returning else {
			return Ok(None);
		};
		let plan = self.compile(rx, plans)?.expect("a returning pipeline always yields a plan");
		Ok(Some(self.bump_box(plan)))
	}
}
