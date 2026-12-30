// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::flow::operator::{LookupObject, OperatorDef};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::{DropNamespaceNode, DropWindowedViewGroupNode};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use super::{
	dependent::{Target, find_connector_dependents, find_flow_dependents, refuse_if_in_use},
	namespace::drop_namespace,
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_windowed_view_group(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropWindowedViewGroupNode,
) -> Result<Variable, ValueError> {
	let group = services.catalog.find_windowed_view_group_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.group.text(),
	)?;

	let Some(group) = group else {
		if plan.if_exists {
			return result_rows(
				&["namespace", "group", "dropped"],
				vec![vec![
					Value::Utf8(plan.namespace.name().to_string()),
					Value::Utf8(plan.group.text().to_string()),
					Value::Bool(false),
				]],
			);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::WindowedViewGroup,
			namespace: plan.namespace.name().to_string(),
			name: plan.group.text().to_string(),
			fragment: plan.group.clone(),
		}
		.into());
	};

	let dags = services.catalog.list_flow_dags_asc(&mut Transaction::Admin(txn))?;
	let flows = services.catalog.list_flows_all(&mut Transaction::Admin(txn))?;
	let external_dags: Vec<_> = dags.into_iter().filter(|dag| dag.id() != group.flow).collect();
	let members = group.members.clone();
	let mut dependents = find_flow_dependents(&services.catalog, txn, &external_dags, &flows, |node_type| {
		matches!(node_type, OperatorDef::SourceView { view } if members.contains(view))
			|| matches!(node_type, OperatorDef::SinkTableView { view, .. } | OperatorDef::SinkRingBufferView { view, .. } | OperatorDef::SinkSeriesView { view, .. } | OperatorDef::SinkQueueView { view } if members.contains(view))
			|| matches!(node_type, OperatorDef::Lookup { right: LookupObject::View(view), .. } if members.contains(view))
	})?;
	for view_id in &group.members {
		let view = services.catalog.get_view(&mut Transaction::Admin(txn), *view_id)?;
		dependents.extend(find_connector_dependents(&services.catalog, txn, |connection| {
			connection.namespace == view.namespace() && connection.name == view.name()
		})?);
	}
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::WindowedViewGroup,
			namespace: plan.namespace.name(),
			name: Some(&plan.group),
			fragment: &plan.group,
		},
		dependents,
	)?;

	let own_name = format!("{}::{}", plan.namespace.name(), plan.group.text());
	let own = services.catalog.find_namespace_by_name(&mut Transaction::Admin(txn), &own_name)?;
	if let Some(ns) = &own
		&& let Some((holds, name)) =
			services.catalog.find_namespace_leftover(&mut Transaction::Admin(txn), ns.id())?
	{
		return Err(CatalogError::WindowedViewGroupNamespaceNotEmpty {
			group: own_name.clone(),
			namespace: own_name.clone(),
			holds,
			name,
			fragment: plan.group.clone(),
		}
		.into());
	}

	for view_id in &group.members {
		let view = services.catalog.get_view(&mut Transaction::Admin(txn), *view_id)?;
		services.catalog.drop_view(txn, view)?;
	}
	if let Some(flow) = flows.iter().find(|flow| flow.id == group.flow) {
		services.catalog.drop_flow(txn, flow.clone())?;
	}
	let group_id = group.id;
	services.catalog.drop_windowed_view_group(txn, group)?;
	if let Some(ns) = own {
		drop_namespace(
			services,
			txn,
			DropNamespaceNode {
				namespace_name: Fragment::internal(&own_name),
				namespace_id: Some(ns.id()),
				if_exists: false,
				cascade: false,
			},
		)?;
	}

	result_rows(
		&["id", "namespace", "group", "dropped"],
		vec![vec![
			Value::Uint64(group_id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.group.text().to_string()),
			Value::Bool(true),
		]],
	)
}
