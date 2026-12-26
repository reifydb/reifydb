// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::{catalog::view::ViewToCreate, store::view::create::ViewStorage};
use reifydb_model::{
	error::diagnostic::{catalog::view_already_exists, flow::flow_transactional_not_supported},
	interface::catalog::change::CatalogTrackViewChangeOperations,
};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::nodes::create::{CompiledViewStorageKind, CreateTransactionalViewNode};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error, error::ValueError, return_error, value::Value};

use super::{extract_view_sort, flow::create_transactional_view_flow};
use crate::{
	flow_sync::{backfill_transactional_view, sync_transactional_views},
	vm::{instruction::result::result_rows, services::Services},
};

pub(crate) fn create_transactional_view(
	services: &Arc<Services>,
	txn: &mut AdminTransaction,
	symbols: &SymbolTable,
	plan: CreateTransactionalViewNode,
) -> Result<Variable, ValueError> {
	if let Some(view) = services.catalog.find_view_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.view.text(),
	)? {
		if plan.if_not_exists {
			return result_rows(
				&["id", "namespace", "view", "created"],
				vec![vec![
					Value::Uint64(view.id().0),
					Value::Utf8(plan.namespace.name().to_string()),
					Value::Utf8(plan.view.text().to_string()),
					Value::Bool(false),
				]],
			);
		}

		return_error!(view_already_exists(plan.view.clone(), plan.namespace.name(), view.name(),));
	}

	if plan.ttl.is_some() {
		return Err(error!(flow_transactional_not_supported("ttl")));
	}

	let storage = match &plan.storage_kind {
		CompiledViewStorageKind::Table {
			partition_by,
		} => ViewStorage::Table {
			partition_by: partition_by.clone(),
		},
		CompiledViewStorageKind::RingBuffer {
			..
		} => return Err(error!(flow_transactional_not_supported("ring buffer storage"))),
		CompiledViewStorageKind::Series {
			..
		} => return Err(error!(flow_transactional_not_supported("series storage"))),
		CompiledViewStorageKind::Queue {
			..
		} => return Err(error!(flow_transactional_not_supported("queue storage"))),
	};

	let sort = extract_view_sort(&plan.as_clause, &plan.view, &plan.columns)?;

	sync_transactional_views(services, Transaction::Admin(txn))?;

	let result = services.catalog.create_transactional_view(
		txn,
		ViewToCreate {
			name: plan.view.clone(),
			namespace: plan.namespace.id(),
			columns: plan.columns,
			storage,
			sort,
		},
	)?;
	txn.track_view_created(result.clone())?;

	create_transactional_view_flow(
		&services.catalog,
		&services.routines,
		&services.operators,
		txn,
		symbols,
		&result,
		*plan.as_clause,
	)?;
	txn.invalidate_flow_diff_need();

	backfill_transactional_view(services, Transaction::Admin(txn), result.id())?;

	result_rows(
		&["id", "namespace", "view", "created"],
		vec![vec![
			Value::Uint64(result.id().0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.view.text().to_string()),
			Value::Bool(true),
		]],
	)
}
