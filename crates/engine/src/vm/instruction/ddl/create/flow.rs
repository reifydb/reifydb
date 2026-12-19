// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::{Catalog, flow::FlowToCreate, name::NameAllowed},
	vtable::system::operator_libary::OperatorLibrary,
};
use reifydb_core::{
	common::TimeDomain,
	error::diagnostic::flow::{
		flow_transactional_not_supported, flow_transactional_reads_deferred_view,
		operator::flow_row_ttl_requires_time,
	},
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::catalog::{
		flow::OperatorId,
		view::{View, ViewKind},
	},
	util::ioc::IocContainer,
};
use reifydb_flow::{
	compiler::compile_flow,
	time_domain::{check_join_drop_requirements, check_window_time_requirements, source_time_domain},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::query::QueryPlan;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error, error::ValueError, fragment::Fragment, return_error};

use crate::{
	flow_check::FlowRegistrationCheckRef,
	vm::instruction::ddl::create::requirements::{
		check_managed_time_requirements, check_operator_with_requirements, ensure_apply_operators_registered,
		ensure_no_lookup, ensure_no_script_routine_call,
	},
};

pub(crate) fn prepare_flow_plan(
	operators: &OperatorLibrary,
	symbols: &SymbolTable,
	plan: &mut QueryPlan,
) -> Result<(), ValueError> {
	ensure_no_script_routine_call(plan, symbols)?;
	ensure_apply_operators_registered(plan, operators)
}

pub(crate) fn check_flow_dag(
	catalog: &Catalog,
	operators: &OperatorLibrary,
	txn: &mut AdminTransaction,
	dag: &FlowDag,
	ioc: &IocContainer,
) -> Result<(), ValueError> {
	check_window_time_requirements(catalog, &mut Transaction::Admin(txn), dag)?;
	check_join_drop_requirements(catalog, &mut Transaction::Admin(txn), dag)?;
	check_managed_time_requirements(catalog, &mut Transaction::Admin(txn), dag, operators)?;
	check_operator_with_requirements(dag, operators)?;
	if let Some(registration) = ioc.try_resolve::<FlowRegistrationCheckRef>() {
		registration.check(txn, dag)?;
	}
	Ok(())
}

pub(crate) fn create_deferred_view_flow(
	catalog: &Catalog,
	routines: &Routines,
	operators: &OperatorLibrary,
	txn: &mut AdminTransaction,
	symbols: &SymbolTable,
	view: &View,
	mut plan: QueryPlan,
	ioc: &IocContainer,
	row_ttl: bool,
) -> Result<(), ValueError> {
	prepare_flow_plan(operators, symbols, &mut plan)?;
	let flow_id = catalog.next_flow_id(txn)?;
	let sink = Some(view);
	let dag = compile_flow(catalog, routines, txn, plan, sink, flow_id)?;
	check_flow_dag(catalog, operators, txn, &dag, ioc)?;
	if row_ttl {
		check_row_ttl_time(catalog, txn, view, &dag)?;
	}
	let flow = build_deferred_flow(view);
	catalog.create_flow(txn, flow, dag)?;
	Ok(())
}

fn check_row_ttl_time(
	catalog: &Catalog,
	transaction: &mut AdminTransaction,
	view: &View,
	dag: &FlowDag,
) -> Result<(), ValueError> {
	if matches!(view, View::Table(_) | View::Series(_))
		&& source_time_domain(catalog, &mut Transaction::Admin(transaction), dag)? == TimeDomain::None
	{
		return Err(error!(flow_row_ttl_requires_time(view.name())));
	}
	Ok(())
}

fn build_deferred_flow(view: &View) -> FlowToCreate {
	FlowToCreate {
		name: Fragment::internal(view.name()),
		namespace: view.namespace(),
		allowed: NameAllowed {
			view: Some(view.id()),
			queue: match view {
				View::Queue(queue) => Some(queue.queue),
				_ => None,
			},
			..NameAllowed::default()
		},
	}
}

fn check_transactional_flow(catalog: &Catalog, txn: &mut AdminTransaction, flow: &FlowDag) -> Result<(), ValueError> {
	for operator_id in flow.topological_order() {
		check_transactional_operator(catalog, txn, flow, operator_id)?;
	}
	Ok(())
}

fn check_transactional_operator(
	catalog: &Catalog,
	transaction: &mut AdminTransaction,
	flow: &FlowDag,
	operator_id: &OperatorId,
) -> Result<(), ValueError> {
	let Some(node) = flow.get_operator(operator_id) else {
		return Ok(());
	};
	if let Some(what) = transactional_unsupported(&node.ty) {
		return_error!(flow_transactional_not_supported(what));
	}
	check_transactional_source(catalog, transaction, &node.ty)
}

fn check_transactional_source(
	catalog: &Catalog,
	transaction: &mut AdminTransaction,
	operator: &OperatorDef,
) -> Result<(), ValueError> {
	let OperatorDef::SourceView {
		view,
		..
	} = operator
	else {
		return Ok(());
	};
	let source = catalog.get_view(&mut Transaction::Admin(transaction), *view)?;
	if source.kind() == ViewKind::Deferred {
		return Err(error!(flow_transactional_reads_deferred_view(source.name())));
	}
	Ok(())
}

fn transactional_unsupported(ty: &OperatorDef) -> Option<&'static str> {
	match ty {
		OperatorDef::SourceTable {
			..
		}
		| OperatorDef::SourceView {
			..
		}
		| OperatorDef::Filter {
			..
		}
		| OperatorDef::Map {
			..
		}
		| OperatorDef::Extend {
			..
		}
		| OperatorDef::Append {}
		| OperatorDef::Sort {
			..
		}
		| OperatorDef::SinkTableView {
			..
		} => None,
		OperatorDef::SourceInlineData {} => Some("inline data source"),
		OperatorDef::SourceRingBuffer {
			..
		} => Some("ring buffer source"),
		OperatorDef::SourceSeries {
			..
		} => Some("series source"),
		OperatorDef::Gate {
			..
		} => Some("gate"),
		OperatorDef::Changes {
			..
		} => Some("changes"),
		OperatorDef::Join {
			..
		} => Some("join"),
		OperatorDef::Lookup {
			..
		} => Some("lookup"),
		OperatorDef::Aggregate {
			..
		} => Some("aggregate"),
		OperatorDef::Take {
			..
		} => Some("take"),
		OperatorDef::Distinct {
			..
		} => Some("distinct"),
		OperatorDef::Apply {
			..
		} => Some("apply"),
		OperatorDef::Window {
			..
		} => Some("window"),
		OperatorDef::SinkRingBufferView {
			..
		} => Some("ring buffer storage"),
		OperatorDef::SinkSeriesView {
			..
		} => Some("series storage"),
		OperatorDef::SinkQueueView {
			..
		} => Some("queue storage"),
		OperatorDef::SinkEphemeralSubscription {
			..
		} => Some("subscription sink"),
	}
}

pub(crate) fn create_transactional_view_flow(
	catalog: &Catalog,
	routines: &Routines,
	operators: &OperatorLibrary,
	txn: &mut AdminTransaction,
	symbols: &SymbolTable,
	view: &View,
	mut plan: QueryPlan,
) -> Result<(), ValueError> {
	ensure_no_lookup(&mut plan)?;
	ensure_no_script_routine_call(&mut plan, symbols)?;
	ensure_apply_operators_registered(&mut plan, operators)?;
	let flow_id = catalog.next_flow_id(txn)?;
	let sink = Some(view);
	let dag = compile_flow(catalog, routines, txn, plan, sink, flow_id)?;
	check_transactional_flow(catalog, txn, &dag)?;
	let flow = build_transactional_flow(view);
	catalog.create_flow(txn, flow, dag)?;
	Ok(())
}

fn build_transactional_flow(view: &View) -> FlowToCreate {
	FlowToCreate {
		name: Fragment::internal(view.name()),
		namespace: view.namespace(),
		allowed: NameAllowed {
			view: Some(view.id()),
			..NameAllowed::default()
		},
	}
}
