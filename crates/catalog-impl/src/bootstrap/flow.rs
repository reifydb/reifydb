// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::series::SeriesColumnToCreate;
use reifydb_core::marker::latency_digest_type;
use reifydb_model::interface::catalog::id::{buffer::SeriesId, column::ColumnId, object::NamespaceId};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use super::{ensure_namespace, metric::ensure_snapshot_series, series_col, series_col_optional};
use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub fn bootstrap_flow(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_FLOW,
		"system::flow",
		"flow",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_FLOW_OPERATOR,
		"system::flow::operator",
		"operator",
		NamespaceId::SYSTEM_FLOW,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_FLOW_OPERATOR_LIBRARY,
		"system::flow::operator::library",
		"library",
		NamespaceId::SYSTEM_FLOW_OPERATOR,
	)?;

	Ok(())
}

pub fn bootstrap_flow_latency(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_FLOW,
		"system::metric::flow",
		"flow",
		NamespaceId::SYSTEM_METRIC,
	)?;
	let ns = ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_FLOW_LATENCY,
		"system::metric::flow::latency",
		"latency",
		NamespaceId::SYSTEM_METRIC_FLOW,
	)?;
	ensure_snapshot_series(
		&catalog_api,
		&mut *admin,
		ns,
		"system::metric::flow::latency",
		SeriesId::FLOW_LATENCY_SNAPSHOTS,
		flow_latency_snapshot_columns(),
		&ColumnId::FLOW_LATENCY_SNAPSHOTS_COLUMNS,
	)?;

	Ok(())
}

fn flow_latency_snapshot_columns() -> Vec<SeriesColumnToCreate> {
	vec![
		series_col("ts", ValueType::DateTime),
		series_col("view_id", ValueType::Uint64),
		series_col("name", ValueType::Utf8),
		series_col("samples", ValueType::Uint64),
		series_col_optional("p50", ValueType::Duration),
		series_col_optional("p90", ValueType::Duration),
		series_col_optional("p100", ValueType::Duration),
		series_col("digest", latency_digest_type()),
		series_col_optional("hop_p50", ValueType::Duration),
		series_col_optional("hop_p90", ValueType::Duration),
		series_col_optional("hop_p100", ValueType::Duration),
		series_col("hop_digest", latency_digest_type()),
	]
}
