// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_core::{common::WindowKind, operator_with::Windows};
use reifydb_rql_compiler::query::QueryPlan;

use super::{is_windowed_node, plan_expressions_and_inputs};

pub(crate) struct MemberCut {
	pub prefix: QueryPlan,
	pub window: QueryPlan,
	pub windows: Windows,
	pub tail: QueryPlan,
}

pub(crate) fn cut_member(prefix: QueryPlan, plan: &QueryPlan) -> Option<MemberCut> {
	let mut tail = plan.clone();
	let mut window = take_windowed_node(&mut tail)?;
	let windows = match &mut window {
		QueryPlan::Apply(node) => mem::take(&mut node.with.windows),
		QueryPlan::Window(node) => mem::take(&mut node.with.windows),
		_ => return None,
	};
	Some(MemberCut {
		prefix,
		window,
		windows,
		tail,
	})
}

pub(crate) fn first_differing_member(cuts: &[MemberCut]) -> Option<usize> {
	let first = cuts.first()?;
	cuts.iter().position(|cut| cut.prefix != first.prefix || cut.window != first.window)
}

pub(crate) fn merges_into_one_node(cuts: &[MemberCut]) -> bool {
	cuts.len() >= 2 && cuts.iter().all(|cut| matches!(cut.windows, Windows::Single(WindowKind::Tumbling { .. }, _)))
}

fn take_windowed_node(plan: &mut QueryPlan) -> Option<QueryPlan> {
	if is_windowed_node(plan) {
		return Some(mem::replace(plan, QueryPlan::SharedWindow));
	}
	let (_, mut inputs) = plan_expressions_and_inputs(plan);
	if inputs.len() != 1 {
		return None;
	}
	take_windowed_node(inputs.pop()?)
}

#[cfg(test)]
mod tests;
