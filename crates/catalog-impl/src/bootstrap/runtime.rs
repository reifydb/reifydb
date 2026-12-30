// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::series::{SeriesColumnToCreate, SeriesToCreate};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::SeriesId, column::ColumnId, durability::Durability, object::NamespaceId},
		series::{SeriesKey, TimestampPrecision},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};
use tracing::info;

use super::{ensure_namespace, metric::ensure_snapshot_ttl};
use crate::{cache::CatalogCache, catalog::CatalogImpl};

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

pub fn bootstrap_runtime(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_RUNTIME,
		"system::metric::runtime",
		"runtime",
		NamespaceId::SYSTEM_METRIC,
	)?;

	for (ns_id, path, local_name, series_id, column_ids) in RUNTIME_DOMAINS {
		let ns = ensure_namespace(
			&catalog_api,
			&mut *admin,
			ns_id,
			path,
			local_name,
			NamespaceId::SYSTEM_METRIC_RUNTIME,
		)?;

		if catalog_api.find_series_by_name(&mut Transaction::Admin(&mut *admin), ns, "snapshots")?.is_none() {
			catalog_api.create_series_with_id(
				&mut *admin,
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
		ensure_snapshot_ttl(&catalog_api, &mut *admin, series_id)?;
	}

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
