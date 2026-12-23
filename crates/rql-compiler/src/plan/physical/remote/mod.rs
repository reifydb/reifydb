// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::internal_err;
use reifydb_rql_plan::nodes;
use reifydb_rql_syntax::{
	ast::ast::{Ast, AstStatement},
	print::{error::PrintError, printer::print_node_lifted},
};
use reifydb_value::error::ValueError;

use crate::plan::physical::PhysicalPlan;

pub(crate) enum PushDown<T = PhysicalPlan> {
	Pushed(PhysicalPlan),
	Local(T),
}

pub(crate) fn try_remote_join(
	left: PhysicalPlan,
	right: PhysicalPlan,
	build: impl FnOnce(AstStatement) -> Result<Ast, (PrintError, AstStatement)>,
) -> Result<PushDown<(PhysicalPlan, PhysicalPlan)>, ValueError> {
	let (mut left, right) = match (left, right) {
		(PhysicalPlan::RemoteScan(left), PhysicalPlan::RemoteScan(right)) if left.address == right.address => {
			(left, right)
		}
		pair => return Ok(PushDown::Local(pair)),
	};
	let nodes::RemoteScanNode {
		address,
		token,
		query,
		local_namespace,
		remote_name,
		variables,
		lifted,
	} = right;
	let Some(statement) = Arc::into_inner(query) else {
		return internal_err!(
			"remote query of {}::{} is shared at join push time",
			local_namespace,
			remote_name
		);
	};
	let join = match build(statement) {
		Ok(join) => join,
		Err((_, statement)) => {
			let right = nodes::RemoteScanNode {
				address,
				token,
				query: Arc::new(statement),
				local_namespace,
				remote_name,
				variables,
				lifted,
			};
			return Ok(PushDown::Local((PhysicalPlan::RemoteScan(left), PhysicalPlan::RemoteScan(right))));
		}
	};
	let Some(query) = Arc::get_mut(&mut left.query) else {
		return internal_err!(
			"remote query of {}::{} is shared at join push time",
			left.local_namespace,
			left.remote_name
		);
	};
	query.nodes.push(join);
	query.has_pipes = true;
	for var in variables {
		if !left.variables.contains(&var) {
			left.variables.push(var);
		}
	}
	Ok(PushDown::Pushed(PhysicalPlan::RemoteScan(left)))
}

pub(crate) fn try_remote_push_down(
	input: PhysicalPlan,
	step: impl FnOnce() -> Result<Ast, PrintError>,
	variables: Vec<String>,
) -> Result<PushDown, ValueError> {
	let PhysicalPlan::RemoteScan(mut remote) = input else {
		return Ok(PushDown::Local(input));
	};
	let step = match step() {
		Ok(step) if print_node_lifted(&step, &remote.lifted).is_ok() => step,
		_ => return Ok(PushDown::Local(PhysicalPlan::RemoteScan(remote))),
	};
	let Some(query) = Arc::get_mut(&mut remote.query) else {
		return internal_err!(
			"remote query of {}::{} is shared at push time",
			remote.local_namespace,
			remote.remote_name
		);
	};
	query.nodes.push(step);
	query.has_pipes = true;
	for var in variables {
		if !remote.variables.contains(&var) {
			remote.variables.push(var);
		}
	}
	Ok(PushDown::Pushed(PhysicalPlan::RemoteScan(remote)))
}

#[cfg(test)]
mod tests;
