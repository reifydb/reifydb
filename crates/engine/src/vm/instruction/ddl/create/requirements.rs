// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{catalog::Catalog, vtable::system::operator_libary::OperatorLibrary};
use reifydb_core::{
	common::{OperatorClass, TimeDomain, WindowKind, WindowRequirements, WindowSize, WindowSizeDomain},
	error::diagnostic::{
		flow::{
			flow_view_calls_script_routine,
			operator::{
				flow_managed_operator_requires_event_time, flow_operator_forget_required,
				flow_operator_with_not_accepted, flow_operator_with_pane_missing,
				flow_operator_with_window_kind_unsupported, flow_operator_with_window_missing,
				flow_operator_with_window_not_supported, flow_operator_with_window_size_slots,
			},
		},
		operation::lookup_outside_deferred_view,
		query,
	},
	flow::{dag::FlowDag, operator::OperatorDef},
	operator_with::ApplyWith,
};
use reifydb_evaluate::{expression::udf_extract::extract_udf_calls, stack::SymbolTable};
use reifydb_flow::time_domain::source_time_domain;
use reifydb_rql::query::QueryPlan;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment};

use crate::vm::instruction::ddl::create::plan_expressions_and_inputs;

pub(crate) fn ensure_no_script_routine_call(plan: &mut QueryPlan, symbols: &SymbolTable) -> Result<(), ValueError> {
	let (expressions, inputs) = plan_expressions_and_inputs(plan);
	for expression in expressions {
		let (_, calls) = extract_udf_calls(expression, symbols, &mut 0);
		if let Some(call) = calls.into_iter().next() {
			return Err(error!(flow_view_calls_script_routine(&call.name, call.fragment)));
		}
	}
	inputs.into_iter().try_for_each(|input| ensure_no_script_routine_call(input, symbols))
}

pub(crate) fn ensure_no_lookup(plan: &mut QueryPlan) -> Result<(), ValueError> {
	if let QueryPlan::Lookup(node) = plan {
		return Err(error!(lookup_outside_deferred_view(node.alias.clone().unwrap_or(Fragment::None))));
	}
	let (_, inputs) = plan_expressions_and_inputs(plan);
	inputs.into_iter().try_for_each(ensure_no_lookup)
}

pub(crate) fn ensure_apply_operators_registered(
	plan: &mut QueryPlan,
	operators: &OperatorLibrary,
) -> Result<(), ValueError> {
	if let QueryPlan::Apply(node) = plan
		&& operators.get(node.operator.text()).is_none()
	{
		return Err(error!(query::unknown_apply_operator(node.operator.clone())));
	}
	let (_, inputs) = plan_expressions_and_inputs(plan);
	inputs.into_iter().try_for_each(|input| ensure_apply_operators_registered(input, operators))
}

pub(crate) fn check_managed_time_requirements(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
	operators: &OperatorLibrary,
) -> Result<(), ValueError> {
	let flow_name = format!("flow {}", flow.id.0);
	for operator_id in flow.topological_order() {
		let Some(node) = flow.get_operator(operator_id) else {
			continue;
		};
		let OperatorDef::Apply {
			operator,
			..
		} = &node.ty
		else {
			continue;
		};
		if operators.get(operator).map(|info| info.class) != Some(OperatorClass::Managed) {
			continue;
		}
		if source_time_domain(catalog, txn, flow)? != TimeDomain::Event {
			return Err(error!(flow_managed_operator_requires_event_time(&flow_name, operator)));
		}
		return Ok(());
	}
	Ok(())
}

pub(crate) fn check_operator_with_requirements(flow: &FlowDag, operators: &OperatorLibrary) -> Result<(), ValueError> {
	for operator_id in flow.topological_order() {
		let Some(node) = flow.get_operator(operator_id) else {
			continue;
		};
		let OperatorDef::Apply {
			operator,
			with,
			..
		} = &node.ty
		else {
			continue;
		};
		let Some(info) = operators.get(operator) else {
			continue;
		};
		match info.class {
			OperatorClass::Nostate => {
				if with != &ApplyWith::default() {
					return Err(error!(flow_operator_with_not_accepted()));
				}
			}
			OperatorClass::Managed => {
				with.check_forget()?;
				if with.forget.is_none() {
					return Err(error!(flow_operator_forget_required()));
				}
			}
			OperatorClass::Unmanaged => with.reject_forget()?,
			OperatorClass::Windowed => {
				if with.forget.is_some() {
					with.check_forget()?;
				}
			}
		}
		check_window_requirements(info.window, with)?;
	}
	Ok(())
}

fn check_window_requirements(requirements: WindowRequirements, with: &ApplyWith) -> Result<(), ValueError> {
	let kind = match (&with.window, requirements.takes_window) {
		(Some(kind), true) => kind,
		(Some(kind), false) => return Err(error!(flow_operator_with_window_not_supported(kind.name()))),
		(None, true) => return Err(error!(flow_operator_with_window_missing())),
		(None, false) => return Ok(()),
	};
	if !requirements.kinds.contains(&kind.name()) {
		return Err(error!(flow_operator_with_window_kind_unsupported(
			kind.name(),
			&requirements.kinds.join(", ")
		)));
	}
	if let (WindowSizeDomain::Time, Some(WindowSize::Slots(count))) = (requirements.domain, kind.size()) {
		return Err(error!(flow_operator_with_window_size_slots(*count)));
	}
	if requirements.needs_pane
		&& matches!(
			kind,
			WindowKind::Rolling {
				pane: None,
				..
			}
		) {
		return Err(error!(flow_operator_with_pane_missing()));
	}
	with.check_session_window()
}
