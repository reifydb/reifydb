// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::flow::operator::{LookupObject, OperatorDef};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropViewNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::{
	Target, find_connector_dependents, find_flow_dependents, find_relationship_dependents, refuse_if_in_use,
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn refuse_subscription_queue(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: &DropViewNode,
) -> Result<(), ValueError> {
	let Some(view_id) = plan.view_id else {
		return Ok(());
	};
	if let Some(subscription) =
		services.catalog.find_durable_subscription_by_view(&mut Transaction::Admin(txn), view_id)?
	{
		let subscription_namespace =
			services.catalog.get_namespace(&mut Transaction::Admin(txn), subscription.namespace)?;
		return Err(CatalogError::DurableSubscriptionQueueView {
			view: plan.view_name.text().to_string(),
			subscription: format!("{}::{}", subscription_namespace.name(), subscription.name),
			fragment: plan.view_name.clone(),
		}
		.into());
	}
	Ok(())
}

pub(crate) fn drop_view(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropViewNode,
) -> Result<Variable, ValueError> {
	let Some(view_id) = plan.view_id else {
		return result_rows(
			&["namespace", "view", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.view_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_view(&mut Transaction::Admin(txn), view_id)?;

	if let Some(group) = services
		.catalog
		.list_windowed_view_groups_all(&mut Transaction::Admin(txn))?
		.into_iter()
		.find(|group| group.members.contains(&view_id))
	{
		let group_namespace = services.catalog.get_namespace(&mut Transaction::Admin(txn), group.namespace)?;
		return Err(CatalogError::WindowedViewGroupMember {
			view: plan.view_name.text().to_string(),
			group: format!("{}::{}", group_namespace.name(), group.name),
			fragment: plan.view_name.clone(),
		}
		.into());
	}

	let dags = services.catalog.list_flow_dags_asc(&mut Transaction::Admin(txn))?;
	let flows = services.catalog.list_flows_all(&mut Transaction::Admin(txn))?;
	let own_flow_id = flows.iter().find(|f| f.namespace == def.namespace() && f.name == def.name()).map(|f| f.id);
	let external_dags: Vec<_> = if let Some(own_id) = own_flow_id {
		dags.iter().filter(|dag| dag.id() != own_id).cloned().collect()
	} else {
		dags
	};
	let mut dependents = find_flow_dependents(&services.catalog, txn, &external_dags, &flows, |node_type| {
		matches!(node_type, OperatorDef::SourceView { view } if *view == view_id)
			|| matches!(node_type, OperatorDef::SinkTableView { view, .. } | OperatorDef::SinkRingBufferView { view, .. } | OperatorDef::SinkSeriesView { view, .. } | OperatorDef::SinkQueueView { view } if *view == view_id)
			|| matches!(node_type, OperatorDef::Lookup { right: LookupObject::View(view), .. } if *view == view_id)
	})?;
	dependents.extend(find_relationship_dependents(&services.catalog, txn, |relationship| {
		relationship.joins(view_id)
	})?);
	dependents.extend(find_connector_dependents(&services.catalog, txn, |connection| {
		connection.namespace == def.namespace() && connection.name == def.name()
	})?);
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::View,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.view_name),
			fragment: &plan.view_name,
		},
		dependents,
	)?;

	services.catalog.drop_view(txn, def)?;

	if let Some(own_id) = own_flow_id
		&& let Some(own_flow) = flows.iter().find(|f| f.id == own_id)
	{
		services.catalog.drop_flow(txn, own_flow.clone())?;
	}

	result_rows(
		&["namespace", "view", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.view_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
