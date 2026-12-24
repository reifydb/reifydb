// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::EventBus;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::SeriesId, column::ColumnId, durability::Durability, object::NamespaceId},
		series::{SeriesKey, TimestampPrecision},
	},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction::{
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};
use tracing::info;

use super::{ensure_namespace, metric::ensure_snapshot_ttl};
use crate::{
	cache::CatalogCache,
	catalog::{
		Catalog,
		series::{SeriesColumnToCreate, SeriesToCreate},
	},
};

const RUNTIME_DOMAINS: [(NamespaceId, &str, &str, SeriesId, &[ColumnId]); 3] = [
	(
		NamespaceId::SYSTEM_METRIC_RUNTIME_MEMORY,
		"system::metric::runtime::memory",
		"memory",
		SeriesId::RUNTIME_MEMORY_SNAPSHOTS,
		&ColumnId::RUNTIME_MEMORY_SNAPSHOTS_COLUMNS,
	),
	(
		NamespaceId::SYSTEM_METRIC_RUNTIME_MVCC,
		"system::metric::runtime::mvcc",
		"mvcc",
		SeriesId::RUNTIME_MVCC_SNAPSHOTS,
		&ColumnId::RUNTIME_MVCC_SNAPSHOTS_COLUMNS,
	),
	(
		NamespaceId::SYSTEM_METRIC_RUNTIME_OPERATOR,
		"system::metric::runtime::operator",
		"operator",
		SeriesId::RUNTIME_OPERATORS_SNAPSHOTS,
		&ColumnId::RUNTIME_OPERATORS_SNAPSHOTS_COLUMNS,
	),
];

pub fn bootstrap_runtime(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	eventbus: &EventBus,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let catalog_api = Catalog::new(catalog.clone());
	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);

	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_METRIC_RUNTIME,
		"system::metric::runtime",
		"runtime",
		NamespaceId::SYSTEM_METRIC,
	)?;

	for (ns_id, path, local_name, series_id, column_ids) in RUNTIME_DOMAINS {
		let ns = ensure_namespace(
			&catalog_api,
			&mut admin,
			ns_id,
			path,
			local_name,
			NamespaceId::SYSTEM_METRIC_RUNTIME,
		)?;

		if catalog_api.find_series_by_name(&mut Transaction::Admin(&mut admin), ns, "snapshots")?.is_none() {
			catalog_api.create_series_with_id(
				&mut admin,
				series_id,
				SeriesToCreate {
					name: Fragment::internal("snapshots"),
					namespace: ns,
					columns: runtime_columns(),
					tag: None,
					key: SeriesKey::DateTime {
						column: "ts".to_string(),
						precision: TimestampPrecision::Millisecond,
					},
					partition_by: vec![],
					time: TimeSource::Processing,
					encoding: None,
					durability: Durability::Persistent,
				},
				column_ids,
			)?;
			info!("Created {path}::snapshots series");
		}
		ensure_snapshot_ttl(&catalog_api, &mut admin, series_id)?;
	}

	admin.commit()?;
	Ok(())
}

fn runtime_col(name: &str, ty: ValueType) -> SeriesColumnToCreate {
	SeriesColumnToCreate {
		name: Fragment::internal(name),
		fragment: Fragment::internal(name),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		dictionary_id: None,
	}
}

fn runtime_columns() -> Vec<SeriesColumnToCreate> {
	vec![
		runtime_col("ts", ValueType::DateTime),
		runtime_col("scope", ValueType::Utf8),
		runtime_col("metric", ValueType::Utf8),
		runtime_col("value", ValueType::Float64),
		runtime_col("unit", ValueType::Utf8),
		runtime_col("kind", ValueType::Utf8),
	]
}
