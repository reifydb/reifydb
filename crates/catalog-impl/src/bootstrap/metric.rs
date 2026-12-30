// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::{
	metric::{REQUEST_HISTORY_CAPACITY, STATEMENT_STATS_CAPACITY},
	ringbuffer::{RingBufferColumnToCreate, RingBufferToCreate},
	series::{SeriesColumnToCreate, SeriesToCreate},
};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		id::{
			buffer::{RingBufferId, SeriesId},
			column::ColumnId,
			durability::Durability,
			object::NamespaceId,
		},
		series::{SeriesKey, TimestampPrecision},
		storage::StorageId,
	},
	row::{RowSettings, Ttl},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};
use tracing::info;

use super::ensure_namespace;
use crate::{cache::CatalogCache, catalog::CatalogImpl, store::row_settings::create::create_row_settings};

pub fn bootstrap_metric_ringbuffers(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	let ns_id = ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC,
		"system::metric",
		"metric",
		NamespaceId::SYSTEM,
	)?;
	if catalog_api
		.find_ringbuffer_by_name(&mut Transaction::Admin(&mut *admin), ns_id, "request_history")?
		.is_none()
	{
		catalog_api.create_ringbuffer_with_id(
			&mut *admin,
			RingBufferId::REQUEST_HISTORY,
			request_history_schema(ns_id),
			&[
				ColumnId::REQUEST_HISTORY_TIMESTAMP,
				ColumnId::REQUEST_HISTORY_OPERATION,
				ColumnId::REQUEST_HISTORY_FINGERPRINT,
				ColumnId::REQUEST_HISTORY_TOTAL_DURATION,
				ColumnId::REQUEST_HISTORY_COMPUTE_DURATION,
				ColumnId::REQUEST_HISTORY_SUCCESS,
				ColumnId::REQUEST_HISTORY_STATEMENT_COUNT,
				ColumnId::REQUEST_HISTORY_NORMALIZED_RQL,
			],
		)?;
		info!("Created system::metric::request_history ring buffer");
	}

	if catalog_api
		.find_ringbuffer_by_name(&mut Transaction::Admin(&mut *admin), ns_id, "statement_stats")?
		.is_none()
	{
		catalog_api.create_ringbuffer_with_id(
			&mut *admin,
			RingBufferId::STATEMENT_STATS,
			statement_stats_schema(ns_id),
			&[
				ColumnId::STATEMENT_STATS_SNAPSHOT_TIMESTAMP,
				ColumnId::STATEMENT_STATS_FINGERPRINT,
				ColumnId::STATEMENT_STATS_NORMALIZED_RQL,
				ColumnId::STATEMENT_STATS_CALLS,
				ColumnId::STATEMENT_STATS_TOTAL_DURATION,
				ColumnId::STATEMENT_STATS_MEAN_DURATION,
				ColumnId::STATEMENT_STATS_MAX_DURATION,
				ColumnId::STATEMENT_STATS_TOTAL_ROWS,
				ColumnId::STATEMENT_STATS_ERRORS,
			],
		)?;
		info!("Created system::metric::statement_stats ring buffer");
	}

	Ok(())
}

fn metric_col(name: &str, ty: ValueType) -> RingBufferColumnToCreate {
	RingBufferColumnToCreate {
		name: Fragment::internal(name),
		fragment: Fragment::internal(name),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		auto_increment: false,
		dictionary_id: None,
	}
}

fn request_history_schema(namespace: NamespaceId) -> RingBufferToCreate {
	RingBufferToCreate {
		name: Fragment::internal("request_history"),
		namespace,
		columns: vec![
			metric_col("ts", ValueType::DateTime),
			metric_col("operation", ValueType::Utf8),
			metric_col("fingerprint", ValueType::Utf8),
			metric_col("total", ValueType::Duration),
			metric_col("compute", ValueType::Duration),
			metric_col("success", ValueType::Bool),
			metric_col("statement_count", ValueType::Uint64),
			metric_col("normalized_rql", ValueType::Utf8),
		],
		capacity: REQUEST_HISTORY_CAPACITY,
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	}
}

fn statement_stats_schema(namespace: NamespaceId) -> RingBufferToCreate {
	RingBufferToCreate {
		name: Fragment::internal("statement_stats"),
		namespace,
		columns: vec![
			metric_col("ts", ValueType::DateTime),
			metric_col("fingerprint", ValueType::Utf8),
			metric_col("normalized_rql", ValueType::Utf8),
			metric_col("calls", ValueType::Uint64),
			metric_col("total", ValueType::Duration),
			metric_col("mean", ValueType::Duration),
			metric_col("max", ValueType::Duration),
			metric_col("total_rows", ValueType::Uint64),
			metric_col("errors", ValueType::Uint64),
		],
		capacity: STATEMENT_STATS_CAPACITY,
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	}
}

pub(crate) fn ensure_snapshot_series(
	catalog_api: &CatalogImpl,
	admin: &mut AdminTransaction,
	ns: NamespaceId,
	path: &str,
	series_id: SeriesId,
	columns: Vec<SeriesColumnToCreate>,
	column_ids: &[ColumnId],
) -> Result<(), ValueError> {
	if catalog_api.find_series_by_name(&mut Transaction::Admin(&mut *admin), ns, "snapshots")?.is_none() {
		catalog_api.create_series_with_id(
			&mut *admin,
			series_id,
			SeriesToCreate {
				name: Fragment::internal("snapshots"),
				namespace: ns,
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
			column_ids,
		)?;
		info!("Created {path}::snapshots series");
	}
	ensure_snapshot_ttl(catalog_api, admin, series_id)
}

pub(crate) fn ensure_snapshot_ttl(
	catalog_api: &CatalogImpl,
	admin: &mut AdminTransaction,
	series_id: SeriesId,
) -> Result<(), ValueError> {
	let storage = StorageId::Series(series_id);
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: catalog_api.get_config_duration(ConfigKey::MetricsSnapshotTtl),
		}),
	};
	if catalog_api.find_row_settings(&mut Transaction::Admin(&mut *admin), storage)?.as_ref() != Some(&settings) {
		create_row_settings(admin, storage, &settings)?;
	}
	Ok(())
}
