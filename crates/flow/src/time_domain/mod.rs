// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::{
	common::{TimeDomain, WindowKind},
	error::diagnostic::flow::{flow_join_drop_requires_event_time, flow_rolling_lag_requires_event_time},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::object::ViewId,
	},
	internal,
	operator_with::{WindowWith, Windows},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

fn declared_source_domain(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
	path: &mut HashSet<FlowId>,
) -> Result<TimeDomain, ValueError> {
	if !path.insert(flow.id) {
		return Err(ValueError(Box::new(internal!(
			"flow {} reaches itself through its own sources",
			flow.id.0
		))));
	}

	let mut resolved: Option<TimeDomain> = None;

	for operator_id in flow.topological_order() {
		let Some(operator) = flow.get_operator(operator_id) else {
			continue;
		};

		let declared = match &operator.ty {
			OperatorDef::SourceTable {
				time_domain,
				..
			}
			| OperatorDef::SourceRingBuffer {
				time_domain,
				..
			}
			| OperatorDef::SourceSeries {
				time_domain,
				..
			} => *time_domain,
			OperatorDef::SourceView {
				view,
			} => upstream_view_domain(catalog, &mut txn.reborrow(), *view, path)?,
			_ => continue,
		};

		resolved = match resolved {
			None | Some(TimeDomain::Event) => Some(declared),
			Some(weaker) => Some(weaker),
		};
	}

	path.remove(&flow.id);

	Ok(resolved.unwrap_or(TimeDomain::Processing))
}

fn view_flow_dag(catalog: &Catalog, txn: &mut Transaction<'_>, view: ViewId) -> Result<FlowDag, ValueError> {
	let Some(def) = catalog.find_view(&mut txn.reborrow(), view)? else {
		return Err(ValueError(Box::new(internal!("view {} has no catalog entry", view.0))));
	};

	if let Some(flow) = catalog.find_flow_by_name(&mut txn.reborrow(), def.namespace(), def.name())? {
		return catalog.get_flow_dag(&mut txn.reborrow(), flow.id);
	}

	let dags = catalog.list_flow_dags_asc(&mut txn.reborrow())?;
	let Some(dag) = dags.into_iter().find(|dag| dag.sink_views().any(|sink| sink == view)) else {
		return Err(ValueError(Box::new(internal!(
			"view {} has no flow to supply its time domain",
			def.name()
		))));
	};

	Ok(dag)
}

fn upstream_view_domain(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	view: ViewId,
	path: &mut HashSet<FlowId>,
) -> Result<TimeDomain, ValueError> {
	let dag = view_flow_dag(catalog, txn, view)?;

	declared_source_domain(catalog, txn, &dag, path)
}

pub fn view_time_domain(catalog: &Catalog, txn: &mut Transaction<'_>, view: ViewId) -> Result<TimeDomain, ValueError> {
	upstream_view_domain(catalog, txn, view, &mut HashSet::new())
}

pub fn source_time_domain(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
) -> Result<TimeDomain, ValueError> {
	declared_source_domain(catalog, txn, flow, &mut HashSet::new())
}

pub fn check_window_time_requirements(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
) -> Result<(), ValueError> {
	let flow_name = format!("flow {}", flow.id.0);

	let mut lagged = false;

	for operator_id in flow.topological_order() {
		let operator = flow.get_operator(operator_id).unwrap();

		if let OperatorDef::Window {
			with:
				WindowWith {
					windows:
						Windows::Single(
							WindowKind::Rolling {
								lag: Some(_),
								..
							},
							_,
						),
					..
				},
			..
		} = &operator.ty
		{
			lagged = true;
			break;
		}
	}

	if lagged && source_time_domain(catalog, txn, flow)? != TimeDomain::Event {
		return Err(ValueError(Box::new(flow_rolling_lag_requires_event_time(&flow_name))));
	}

	Ok(())
}

pub fn check_join_drop_requirements(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
) -> Result<(), ValueError> {
	let flow_name = format!("flow {}", flow.id.0);
	let mut timed_inputs = Vec::new();

	for operator_id in flow.topological_order() {
		let Some(operator) = flow.get_operator(operator_id) else {
			continue;
		};
		match &operator.ty {
			OperatorDef::Join {
				with,
				..
			} => {
				if with.effective_drop_left().is_some() {
					timed_inputs.push(side_input(operator, 0)?);
				}
				if with.effective_drop_right().is_some() {
					timed_inputs.push(side_input(operator, 1)?);
				}
			}
			OperatorDef::Lookup {
				with,
				..
			} if with.effective_drop().is_some() => timed_inputs.push(side_input(operator, 0)?),
			_ => {}
		}
	}

	if timed_inputs.is_empty() {
		return Ok(());
	}

	for input in timed_inputs {
		if !fed_by_event_time_only(catalog, txn, flow, input)? {
			return Err(ValueError(Box::new(flow_join_drop_requires_event_time(&flow_name))));
		}
	}

	Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinTime {
	Newer,
	Left,
	Right,
}

pub fn join_time(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
	join: OperatorId,
) -> Result<JoinTime, ValueError> {
	let Some(node) = flow.get_operator(&join) else {
		return Err(ValueError(Box::new(internal!("flow {} has no operator {}", flow.id.0, join.0))));
	};
	let left = fed_by_event_time_only(catalog, txn, flow, side_input(node, 0)?)?;
	let right = fed_by_event_time_only(catalog, txn, flow, side_input(node, 1)?)?;
	Ok(match (left, right) {
		(true, false) => JoinTime::Left,
		(false, true) => JoinTime::Right,
		_ => JoinTime::Newer,
	})
}

fn side_input(operator: &FlowNode, side: usize) -> Result<OperatorId, ValueError> {
	match operator.inputs.get(side) {
		Some(input) => Ok(*input),
		None => Err(ValueError(Box::new(internal!("operator {} has no input {}", operator.id.0, side)))),
	}
}

fn fed_by_event_time_only(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: &FlowDag,
	input: OperatorId,
) -> Result<bool, ValueError> {
	let mut path = HashSet::from([flow.id]);
	let mut seen = HashSet::new();
	let mut pending = vec![input];

	while let Some(operator_id) = pending.pop() {
		if !seen.insert(operator_id) {
			continue;
		}
		let Some(operator) = flow.get_operator(&operator_id) else {
			return Err(ValueError(Box::new(internal!(
				"flow {} has no operator {}",
				flow.id.0,
				operator_id.0
			))));
		};
		if !operator.ty.is_source() {
			pending.extend(operator.inputs.iter().copied());
		} else if !source_is_event(catalog, txn, &operator.ty, &mut path)? {
			return Ok(false);
		}
	}

	Ok(true)
}

fn source_is_event(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	source: &OperatorDef,
	path: &mut HashSet<FlowId>,
) -> Result<bool, ValueError> {
	match source {
		OperatorDef::SourceTable {
			time_domain,
			..
		}
		| OperatorDef::SourceRingBuffer {
			time_domain,
			..
		}
		| OperatorDef::SourceSeries {
			time_domain,
			..
		} => Ok(*time_domain == TimeDomain::Event),
		OperatorDef::SourceView {
			view,
		} => view_is_event(catalog, txn, *view, path),
		_ => Ok(false),
	}
}

fn view_is_event(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	view: ViewId,
	path: &mut HashSet<FlowId>,
) -> Result<bool, ValueError> {
	let dag = view_flow_dag(catalog, txn, view)?;

	if !path.insert(dag.id) {
		return Err(ValueError(Box::new(internal!(
			"flow {} reaches itself through its own sources",
			dag.id.0
		))));
	}

	let mut event = true;
	for operator_id in dag.topological_order() {
		let Some(operator) = dag.get_operator(operator_id) else {
			continue;
		};
		if operator.ty.is_source() && !source_is_event(catalog, txn, &operator.ty, path)? {
			event = false;
			break;
		}
	}

	path.remove(&dag.id);

	Ok(event)
}

#[cfg(test)]
mod tests;
