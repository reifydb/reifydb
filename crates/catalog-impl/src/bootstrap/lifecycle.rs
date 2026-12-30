// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::series::SeriesColumnToCreate;
use reifydb_model::interface::catalog::id::{buffer::SeriesId, column::ColumnId, object::NamespaceId};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use super::{ensure_namespace, metric::ensure_snapshot_series, series_col, series_col_optional};
use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub fn bootstrap_lifecycle(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	let ns = ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_LIFECYCLE,
		"system::metric::lifecycle",
		"lifecycle",
		NamespaceId::SYSTEM_METRIC,
	)?;
	ensure_snapshot_series(
		&catalog_api,
		&mut *admin,
		ns,
		"system::metric::lifecycle",
		SeriesId::LIFECYCLE_SNAPSHOTS,
		lifecycle_snapshot_columns(),
		&ColumnId::LIFECYCLE_SNAPSHOTS_COLUMNS,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_LIFECYCLE_EVENT_TIME,
		"system::metric::lifecycle::event_time",
		"event_time",
		NamespaceId::SYSTEM_METRIC_LIFECYCLE,
	)?;

	Ok(())
}

fn lifecycle_snapshot_columns() -> Vec<SeriesColumnToCreate> {
	vec![
		series_col("ts", ValueType::DateTime),
		series_col("class", ValueType::Utf8),
		series_col_optional("binding", ValueType::Utf8),
		series_col("floor_version", ValueType::Uint64),
		series_col("backlog_hint", ValueType::Uint64),
		series_col("work_done", ValueType::Uint64),
		series_col("slices", ValueType::Uint64),
		series_col("stuck_slices", ValueType::Uint64),
		series_col("budget_exhausted_slices", ValueType::Uint64),
		series_col("gated_slices", ValueType::Uint64),
		series_col("abandoned_partition_cleanups", ValueType::Uint64),
	]
}
