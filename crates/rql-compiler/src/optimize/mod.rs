// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod fold;
pub(crate) mod rules;
pub mod walk;

use reifydb_rql_expression::Expression;
use reifydb_rql_plan::physical::PhysicalPlan;

pub fn optimize_physical(plan: &mut PhysicalPlan) {
	walk::walk_expressions_mut(plan, &mut unless_lifted(fold::fold), &mut unless_lifted(fold::fold_projection));
}

fn unless_lifted(fold: fn(&mut Expression)) -> impl FnMut(&mut Expression) {
	move |expression| {
		if !expression.has_lifted() {
			fold(expression);
		}
	}
}
