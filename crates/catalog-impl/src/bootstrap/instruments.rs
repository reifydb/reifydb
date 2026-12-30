// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::series::SeriesColumnToCreate;
use reifydb_model::interface::catalog::id::{buffer::SeriesId, column::ColumnId, object::NamespaceId};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use super::{ensure_namespace, metric::ensure_snapshot_series, series_col};
use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub fn bootstrap_instruments(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	let ns = ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_INSTRUMENT,
		"system::metric::instrument",
		"instrument",
		NamespaceId::SYSTEM_METRIC,
	)?;
	ensure_snapshot_series(
		&catalog_api,
		&mut *admin,
		ns,
		"system::metric::instrument",
		SeriesId::INSTRUMENTS_SNAPSHOTS,
		instruments_snapshot_columns(),
		&ColumnId::INSTRUMENTS_SNAPSHOTS_COLUMNS,
	)?;

	Ok(())
}

fn instruments_snapshot_columns() -> Vec<SeriesColumnToCreate> {
	vec![
		series_col("ts", ValueType::DateTime),
		series_col("scope", ValueType::Utf8),
		series_col("metric", ValueType::Utf8),
		series_col("value", ValueType::Float64),
		series_col("unit", ValueType::Utf8),
		series_col("kind", ValueType::Utf8),
	]
}
