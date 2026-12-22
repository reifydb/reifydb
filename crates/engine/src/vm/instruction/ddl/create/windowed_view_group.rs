// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::{
		flow::FlowToCreate,
		name::{NameAllowed, QualifiedName},
		namespace::NamespaceToCreate,
		view::ViewToCreate,
		windowed_view_group::WindowedViewGroupToCreate,
	},
	error::{CatalogError, CatalogObjectKind, NameKind},
	store::row_settings::create::create_row_settings,
};
use reifydb_core::{
	error::diagnostic::{catalog::view_already_exists, flow::flow_source_required},
	interface::catalog::{
		change::CatalogTrackViewChangeOperations, namespace::Namespace, storage::StorageId, view::View,
	},
	internal,
	operator_with::Windows,
	row::RowSettings,
};
use reifydb_flow::compiler::{
	compile_group_flow,
	group::{GroupMember, compile_merged_group_flow},
};
use reifydb_rql_compiler::error::RqlError;
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::{nodes::create::CreateDeferredWindowedViewGroupNode, query::QueryPlan};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error, error::ValueError, return_error, value::Value};

use super::{
	count_windowed_nodes, extract_view_sort,
	flow::{check_flow_dag, prepare_flow_plan},
	group_plan::{MemberCut, cut_member, first_differing_member, merges_into_one_node},
	split_at_windowed_node, view_storage,
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_deferred_windowed_view_group(
	services: &Services,
	txn: &mut AdminTransaction,
	symbols: &SymbolTable,
	plan: CreateDeferredWindowedViewGroupNode,
) -> Result<Variable, ValueError> {
	if services
		.catalog
		.find_windowed_view_group_by_name(&mut Transaction::Admin(txn), plan.namespace.id(), plan.group.text())?
		.is_some()
	{
		return Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::WindowedViewGroup,
			namespace: plan.namespace.name().to_string(),
			name: plan.group.text().to_string(),
			fragment: plan.group.clone(),
		}
		.into());
	}
	services.catalog.reject_name_taken(
		&mut Transaction::Admin(txn),
		QualifiedName {
			namespace: plan.namespace.id(),
			name: &plan.group,
		},
		NameKind::WindowedViewGroup,
	)?;
	let own: Option<Namespace> = if plan.members.iter().any(|member| member.namespace.is_none()) {
		Some(services.catalog.create_namespace(
			txn,
			NamespaceToCreate {
				namespace_fragment: None,
				name: format!("{}::{}", plan.namespace.name(), plan.group.text()),
				local_name: plan.group.text().to_string(),
				parent_id: plan.namespace.id(),
				grpc: None,
				token: None,
			},
		)?)
	} else {
		None
	};

	let mut member_plans: Vec<(QueryPlan, View)> = Vec::with_capacity(plan.members.len());
	let mut prefixes: Vec<QueryPlan> = Vec::with_capacity(plan.members.len());
	for member in plan.members {
		let Some(member_ns) = member.namespace.as_ref().or(own.as_ref()) else {
			return Err(error!(internal!("windowed view group member has no namespace")));
		};
		if let Some(view) = services.catalog.find_view_by_name(
			&mut Transaction::Admin(txn),
			member_ns.id(),
			member.view.text(),
		)? {
			return_error!(view_already_exists(member.view.clone(), member_ns.name(), view.name()));
		}

		let mut as_clause = member.as_clause;
		prepare_flow_plan(&services.operators, symbols, &mut as_clause)?;
		if count_windowed_nodes(&mut as_clause) != 1 {
			return Err(RqlError::WindowedViewGroupRequiresOneWindow {
				fragment: plan.group.clone(),
			}
			.into());
		}
		let member_prefix = match split_at_windowed_node(&mut as_clause) {
			None => {
				return Err(RqlError::WindowedViewGroupWindowNotOnMainChain {
					fragment: plan.group.clone(),
				}
				.into());
			}
			Some(None) => return Err(ValueError(Box::new(flow_source_required()))),
			Some(Some(member_prefix)) => member_prefix,
		};
		prefixes.push(member_prefix);

		let sort = extract_view_sort(&as_clause, &plan.columns);
		let view = services.catalog.create_deferred_view(
			txn,
			ViewToCreate {
				name: member.view.clone(),
				namespace: member_ns.id(),
				columns: plan.columns.clone(),
				storage: view_storage(&plan.storage_kind),
				sort,
			},
		)?;
		txn.track_view_created(view.clone())?;

		if let Some(ttl) = &member.ttl {
			create_row_settings(
				txn,
				StorageId::View(view.id()),
				&RowSettings {
					ttl: Some(ttl.clone()),
					persistent: member.persistent,
				},
			)?;
			services.catalog.create_ttl_eviction(txn, StorageId::View(view.id()), member.ttl_eviction)?;
		}

		member_plans.push((as_clause, view));
	}

	if prefixes.is_empty() {
		return Err(RqlError::WindowedViewGroupNoMembers {
			fragment: plan.group.clone(),
		}
		.into());
	}
	let mut cuts: Vec<MemberCut> = Vec::with_capacity(prefixes.len());
	for (prefix, (member_plan, _)) in prefixes.into_iter().zip(&member_plans) {
		let Some(cut) = cut_member(prefix, member_plan) else {
			return Err(error!(internal!("windowed view group member holds no window on its main chain")));
		};
		cuts.push(cut);
	}
	if let Some(index) = first_differing_member(&cuts) {
		return Err(RqlError::WindowedViewGroupMembersDiffer {
			member: member_plans[index].1.name().to_string(),
			fragment: plan.group.clone(),
		}
		.into());
	}

	let member_ids = member_plans.iter().map(|(_, view)| view.id()).collect::<Vec<_>>();
	let member_count = member_ids.len();
	let flow_id = services.catalog.next_flow_id(txn)?;
	let dag = if merges_into_one_node(&cuts) {
		let (prefix, window) = match cuts.first() {
			Some(first) => (first.prefix.clone(), first.window.clone()),
			None => return Err(error!(internal!("windowed view group holds no member"))),
		};
		let mut members = Vec::with_capacity(cuts.len());
		for (cut, (_, view)) in cuts.into_iter().zip(member_plans) {
			let Windows::Single(window, immutable) = cut.windows else {
				return Err(error!(internal!(
					"a merged windowed view group member holds no single window"
				)));
			};
			members.push(GroupMember {
				window,
				immutable,
				tail: cut.tail,
				view,
			});
		}
		compile_merged_group_flow(&services.catalog, &services.routines, txn, prefix, window, members, flow_id)?
	} else {
		let Some(first) = cuts.into_iter().next() else {
			return Err(error!(internal!("windowed view group holds no member")));
		};
		compile_group_flow(&services.catalog, &services.routines, txn, first.prefix, member_plans, flow_id)?
	};
	check_flow_dag(&services.catalog, &services.operators, txn, &dag, &services.ioc, &plan.group)?;
	let flow = services.catalog.create_flow(
		txn,
		FlowToCreate {
			name: plan.group.clone(),
			namespace: plan.namespace.id(),
			allowed: NameAllowed {
				namespace: own.as_ref().map(|ns| ns.id()),
				..NameAllowed::default()
			},
		},
		dag,
	)?;

	let group = services.catalog.create_windowed_view_group(
		txn,
		WindowedViewGroupToCreate {
			name: plan.group.clone(),
			namespace: plan.namespace.id(),
			flow: flow.id,
			members: member_ids,
		},
	)?;

	result_rows(
		&["id", "namespace", "group", "flow", "members", "created"],
		vec![vec![
			Value::Uint64(group.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.group.text().to_string()),
			Value::Uint64(flow.id.0),
			Value::Uint64(member_count as u64),
			Value::Bool(true),
		]],
	)
}
