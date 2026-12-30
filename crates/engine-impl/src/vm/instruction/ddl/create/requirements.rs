// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{catalog::Catalog, vtable::operator_library::OperatorLibrary};
use reifydb_flow::time_domain::source_time_domain;
use reifydb_model::{
	common::{
		OperatorClass, TimeDomain, WindowKind, WindowNeeds, WindowRequirements, WindowSize, WindowSizeDomain,
	},
	error::diagnostic::{
		flow::{
			flow_view_calls_script_routine,
			operator::{
				flow_managed_operator_requires_event_time, flow_operator_forget_required,
				flow_operator_with_not_accepted, flow_operator_with_pane_missing,
				flow_operator_with_window_kind_unsupported, flow_operator_with_window_missing,
				flow_operator_with_window_never_closes, flow_operator_with_window_not_supported,
				flow_operator_with_window_size_slots,
			},
		},
		operation::lookup_outside_deferred_view,
		query,
	},
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::catalog::flow::OperatorId,
	operator_with::{ApplyWith, Windows},
};
use reifydb_rql_evaluate::{
	expression::udf_extract::{ExtractedStep, ExtractedUdf, extract_udf_calls},
	stack::SymbolTable,
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::query::QueryPlan;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment};

use crate::vm::instruction::ddl::create::plan_expressions_and_inputs;

pub(crate) fn ensure_no_script_routine_call(plan: &mut QueryPlan, symbols: &SymbolTable) -> Result<(), ValueError> {
	let (expressions, inputs) = plan_expressions_and_inputs(plan);
	refuse_script_routine_calls(expressions, symbols)?;
	for input in inputs {
		ensure_no_script_routine_call(input, symbols)?;
	}
	Ok(())
}

fn refuse_script_routine_calls(expressions: Vec<&mut Expression>, symbols: &SymbolTable) -> Result<(), ValueError> {
	for expression in expressions {
		let (_, steps) = extract_udf_calls(expression, symbols, &mut 0);
		if let Some(call) = first_call(steps) {
			return Err(error!(flow_view_calls_script_routine(&call.name, call.fragment)));
		}
	}
	Ok(())
}

fn first_call(steps: Vec<ExtractedStep>) -> Option<ExtractedUdf> {
	steps.into_iter().find_map(|step| match step {
		ExtractedStep::Call(call) => Some(call),
		ExtractedStep::Condition(_) => None,
	})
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
	check_operator_registered(plan, operators)?;
	let (_, inputs) = plan_expressions_and_inputs(plan);
	for input in inputs {
		ensure_apply_operators_registered(input, operators)?;
	}
	Ok(())
}

fn check_operator_registered(plan: &QueryPlan, operators: &OperatorLibrary) -> Result<(), ValueError> {
	if let QueryPlan::Apply(node) = plan
		&& operators.get(node.operator.text()).is_none()
	{
		return Err(error!(query::unknown_apply_operator(node.operator.clone())));
	}
	Ok(())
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
		check_operator_with(flow, operator_id, operators)?;
	}
	Ok(())
}

fn check_operator_with(
	flow: &FlowDag,
	operator_id: &OperatorId,
	operators: &OperatorLibrary,
) -> Result<(), ValueError> {
	let Some(node) = flow.get_operator(operator_id) else {
		return Ok(());
	};
	let OperatorDef::Apply {
		operator,
		with,
		..
	} = &node.ty
	else {
		return Ok(());
	};
	let Some(info) = operators.get(operator) else {
		return Ok(());
	};
	check_class_requirements(info.class, with)?;
	check_window_requirements(info.window, with)
}

fn check_class_requirements(class: OperatorClass, with: &ApplyWith) -> Result<(), ValueError> {
	match class {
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
	Ok(())
}

fn check_window_requirements(requirements: WindowRequirements, with: &ApplyWith) -> Result<(), ValueError> {
	let Windows::Members(members) = &with.windows else {
		return check_one_window_requirements(requirements, with);
	};
	members.iter().try_for_each(|member| {
		check_one_window_requirements(
			requirements,
			&ApplyWith {
				windows: Windows::Single(member.window.clone(), member.immutable),
				drop: with.drop,
				forget: with.forget,
			},
		)
	})
}

fn check_one_window_requirements(requirements: WindowRequirements, with: &ApplyWith) -> Result<(), ValueError> {
	let kind = match (with.windows.one()?, requirements.takes_window) {
		(Some((kind, _)), true) => kind,
		(Some((kind, _)), false) => return Err(error!(flow_operator_with_window_not_supported(kind.name()))),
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
	if requirements.needs.has(WindowNeeds::PANE)
		&& matches!(
			kind,
			WindowKind::Rolling {
				pane: None,
				..
			}
		) {
		return Err(error!(flow_operator_with_pane_missing()));
	}
	if requirements.never_closes(with) {
		return Err(error!(flow_operator_with_window_never_closes()));
	}
	with.check_session_window()
}
