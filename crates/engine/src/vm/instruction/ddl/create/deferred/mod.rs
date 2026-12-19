// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::{
		queue::{QueueColumnToCreate, QueueToCreate},
		view::ViewToCreate,
	},
	store::{row_settings::create::create_row_settings, view::create::ViewStorage},
};
use reifydb_core::{
	common::TimeSource,
	error::diagnostic::catalog::view_already_exists,
	interface::catalog::{change::CatalogTrackViewChangeOperations, storage::StorageId},
	row::RowSettings,
};
use reifydb_rql_compiler::nodes::create::{CompiledViewStorageKind, CreateDeferredViewNode};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, return_error, value::Value};

use super::{extract_view_sort, flow::create_deferred_view_flow, view_storage};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_deferred_view(
	services: &Services,
	txn: &mut AdminTransaction,
	symbols: &SymbolTable,
	plan: CreateDeferredViewNode,
) -> Result<Variable, ValueError> {
	if let Some(view) = services.catalog.find_view_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.view.text(),
	)? {
		return_error!(view_already_exists(plan.view.clone(), plan.namespace.name(), view.name(),));
	}

	let storage = match &plan.storage_kind {
		CompiledViewStorageKind::Queue {
			partition_by,
			dispatch,
			done,
			retry,
		} => {
			let queue = services.catalog.create_queue(
				txn,
				QueueToCreate {
					name: plan.view.clone(),
					namespace: plan.namespace.id(),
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
					partition_by: partition_by.clone(),
					dispatch: dispatch.clone(),
					deduplicate: None,
					done: done.clone(),
					retry: retry.clone(),
					time: TimeSource::None,
				},
			)?;
			ViewStorage::Queue {
				queue: queue.id,
				partition_by: partition_by.clone(),
			}
		}
		other => view_storage(other),
	};

	let sort = extract_view_sort(&plan.as_clause, &plan.columns);

	let result = services.catalog.create_deferred_view(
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

	if let Some(ttl) = &plan.ttl {
		create_row_settings(
			txn,
			StorageId::View(result.id()),
			&RowSettings {
				ttl: Some(ttl.clone()),
				persistent: plan.persistent,
			},
		)?;
		services.catalog.create_ttl_eviction(txn, StorageId::View(result.id()), plan.ttl_eviction)?;
	}

	create_deferred_view_flow(
		&services.catalog,
		&services.routines,
		&services.operators,
		txn,
		symbols,
		&result,
		*plan.as_clause,
		&services.ioc,
		plan.ttl.is_some(),
	)?;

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

#[cfg(test)]
pub mod tests;
