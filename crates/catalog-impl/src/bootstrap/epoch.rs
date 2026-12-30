// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::series::SeriesColumnToCreate;
use reifydb_model::interface::catalog::id::{buffer::SeriesId, column::ColumnId, object::NamespaceId};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use super::{ensure_namespace, metric::ensure_snapshot_series, series_col};
use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub fn bootstrap_epoch(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	let ns = ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_EPOCH,
		"system::metric::epoch",
		"epoch",
		NamespaceId::SYSTEM_METRIC,
	)?;
	ensure_snapshot_series(
		&catalog_api,
		&mut *admin,
		ns,
		"system::metric::epoch",
		SeriesId::EPOCH_SNAPSHOTS,
		epoch_snapshot_columns(),
		&ColumnId::EPOCH_SNAPSHOTS_COLUMNS,
	)?;

	Ok(())
}

fn epoch_snapshot_columns() -> Vec<SeriesColumnToCreate> {
	vec![
		series_col("ts", ValueType::DateTime),
		series_col("samples", ValueType::Uint64),
		series_col("durable_samples", ValueType::Uint64),
		series_col("coverage", ValueType::Duration),
		series_col("guaranteed_coverage", ValueType::Duration),
		series_col("pruned", ValueType::Uint64),
		series_col("unresolved_lookups", ValueType::Uint64),
	]
}
