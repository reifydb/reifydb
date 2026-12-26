// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::{
		durable_subscription::DurableSubscriptionToCreate,
		flow::FlowToCreate,
		name::{NameAllowed, QualifiedName},
		queue::{QueueColumnToCreate, QueueToCreate},
		view::ViewToCreate,
	},
	error::{
		CatalogError,
		kind::{CatalogObjectKind, NameKind},
	},
	store::view::create::ViewStorage,
};
use reifydb_flow::compiler::compile_flow;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{change::CatalogTrackViewChangeOperations, id::object::NamespaceId},
};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::nodes::create::CreateDurableSubscriptionNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use super::{
	extract_view_sort,
	flow::{check_flow_dag, prepare_flow_plan},
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_durable_subscription(
	services: &Services,
	txn: &mut AdminTransaction,
	symbols: &SymbolTable,
	plan: CreateDurableSubscriptionNode,
) -> Result<Variable, ValueError> {
	if services
		.catalog
		.find_durable_subscription_by_name(
			&mut Transaction::Admin(txn),
			plan.namespace.id(),
			plan.subscription.text(),
		)?
		.is_some()
	{
		return Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::DurableSubscription,
			namespace: plan.namespace.name().to_string(),
			name: plan.subscription.text().to_string(),
			fragment: plan.subscription.clone(),
		}
		.into());
	}
	services.catalog.reject_name_taken(
		&mut Transaction::Admin(txn),
		QualifiedName {
			namespace: plan.namespace.id(),
			name: &plan.subscription,
		},
		NameKind::DurableSubscription,
	)?;

	let id = services.catalog.next_durable_subscription_id(txn)?;
	let name = Fragment::internal(format!("ds_{}", id.0));
	let allowed = NameAllowed {
		subscription_queue_namespace: true,
		..NameAllowed::default()
	};

	let queue = services.catalog.create_queue_allowing(
		txn,
		QueueToCreate {
			name: name.clone(),
			namespace: NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
			columns: plan
				.columns
				.iter()
				.map(|column| QueueColumnToCreate {
					name: column.name.clone(),
					fragment: column.fragment.clone(),
					constraint: column.constraint.clone(),
					properties: vec![],
					auto_increment: false,
					dictionary_id: column.dictionary_id,
				})
				.collect(),
			partition_by: plan.partition_by.clone(),
			dispatch: plan.dispatch,
			deduplicate: None,
			done: plan.done,
			retry: plan.retry,
			time: TimeSource::Processing,
		},
		allowed,
	)?;

	let sort = extract_view_sort(&plan.as_clause, &plan.subscription, &plan.columns)?;
	let view = services.catalog.create_deferred_view_allowing(
		txn,
		ViewToCreate {
			name: name.clone(),
			namespace: NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
			columns: plan.columns,
			storage: ViewStorage::Queue {
				queue: queue.id,
				partition_by: plan.partition_by,
			},
			sort,
		},
		allowed,
	)?;
	txn.track_view_created(view.clone())?;

	let mut as_clause = *plan.as_clause;
	prepare_flow_plan(&services.operators, symbols, &mut as_clause)?;
	let flow_id = services.catalog.next_flow_id(txn)?;
	let dag = compile_flow(&services.catalog, &services.routines, txn, as_clause, Some(&view), flow_id)?;
	check_flow_dag(&services.catalog, &services.operators, txn, &dag, &services.ioc, &plan.subscription)?;
	services.catalog.create_flow(
		txn,
		FlowToCreate {
			name,
			namespace: NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
			allowed: NameAllowed {
				view: Some(view.id()),
				queue: Some(queue.id),
				..allowed
			},
		},
		dag,
	)?;

	let owner = txn.context().identity.current;
	let subscription = services.catalog.create_durable_subscription(
		txn,
		id,
		DurableSubscriptionToCreate {
			name: plan.subscription.clone(),
			namespace: plan.namespace.id(),
			owner,
			view: view.id(),
		},
	)?;

	result_rows(
		&["id", "namespace", "subscription", "created"],
		vec![vec![
			Value::Uint64(subscription.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.subscription.text().to_string()),
			Value::Bool(true),
		]],
	)
}
