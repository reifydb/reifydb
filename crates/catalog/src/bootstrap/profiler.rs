// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::EventBus;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::SeriesId, column::ColumnId, durability::Durability, object::NamespaceId},
		series::{Series, SeriesKey, TimestampPrecision},
	},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction::{
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::value_type::ValueType};
use tracing::info;

use super::{ensure_namespace, metric::ensure_snapshot_ttl, series_col, series_col_optional};
use crate::{
	cache::CatalogCache,
	catalog::{
		Catalog,
		series::{SeriesColumnToCreate, SeriesToCreate},
	},
};

pub fn bootstrap_profiler(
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
		NamespaceId::SYSTEM_METRIC_PROFILER,
		"system::metric::profiler",
		"profiler",
		NamespaceId::SYSTEM_METRIC,
	)?;

	let spans_ns = ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_METRIC_PROFILER_SPAN,
		"system::metric::profiler::span",
		"span",
		NamespaceId::SYSTEM_METRIC_PROFILER,
	)?;

	let columns = spans_snapshot_columns();
	let existing = catalog_api.find_series_by_name(&mut Transaction::Admin(&mut admin), spans_ns, "snapshots")?;
	let create = match existing {
		Some(series) if matches_columns(&series, &columns) => false,
		Some(series) => {
			catalog_api.drop_series(&mut admin, series)?;
			info!("Dropped system::metric::profiler::span::snapshots series with drifted columns");
			true
		}
		None => true,
	};

	if create {
		catalog_api.create_series_with_id(
			&mut admin,
			SeriesId::PROFILER_SPANS_SNAPSHOTS,
			SeriesToCreate {
				name: Fragment::internal("snapshots"),
				namespace: spans_ns,
				columns,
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
			&ColumnId::PROFILER_SPANS_SNAPSHOTS_COLUMNS,
		)?;
		info!("Created system::metric::profiler::span::snapshots series");
	}
	ensure_snapshot_ttl(&catalog_api, &mut admin, SeriesId::PROFILER_SPANS_SNAPSHOTS)?;

	admin.commit()?;
	Ok(())
}

fn matches_columns(series: &Series, columns: &[SeriesColumnToCreate]) -> bool {
	series.columns.len() == columns.len()
		&& series.columns.iter().zip(columns).all(|(existing, expected)| {
			existing.name == expected.name.text()
				&& existing.constraint.get_type() == expected.constraint.get_type()
				&& existing.constraint.is_optional() == expected.constraint.is_optional()
		})
}

fn spans_snapshot_columns() -> Vec<SeriesColumnToCreate> {
	vec![
		series_col("ts", ValueType::DateTime),
		series_col("category", ValueType::Utf8),
		series_col("span_name", ValueType::Utf8),
		series_col_optional("dimension_1", ValueType::Utf8),
		series_col_optional("dimension_2", ValueType::Utf8),
		series_col("calls", ValueType::Uint64),
		series_col("total", ValueType::Duration),
		series_col("p50", ValueType::Duration),
		series_col("p75", ValueType::Duration),
		series_col("p90", ValueType::Duration),
		series_col("p95", ValueType::Duration),
		series_col("p98", ValueType::Duration),
		series_col("p100", ValueType::Duration),
		series_col("input_rows", ValueType::Uint64),
		series_col("output_rows", ValueType::Uint64),
		series_col("lock_wait", ValueType::Duration),
	]
}
