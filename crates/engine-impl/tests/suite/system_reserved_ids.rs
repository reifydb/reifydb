// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Bootstrap-created system series must take hardcoded IDs from the reserved `< 16385` block rather than draw
//! from the shared `SOURCE_KEY`/`COLUMN_KEY` counters; otherwise adding a system series shifts every user
//! source and column ID upward.

use std::sync::Arc;

use reifydb_catalog_api::catalog::{
	namespace::NamespaceToCreate,
	table::{TableColumnToCreate, TableToCreate},
};
use reifydb_catalog_impl::{bootstrap::bootstrap_system_objects, cache_of, new_catalog};
use reifydb_core::event::EventBus;
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::id::{
		buffer::SeriesId,
		column::ColumnId,
		durability::Durability,
		object::{NamespaceId, TableId},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::{
	interceptor::interceptors::Interceptors,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

#[test]
fn system_series_use_reserved_ids_and_first_user_source_starts_at_16385() {
	let test_engine = TestEngine::new();
	let engine = (*test_engine).clone();

	let services = engine.services();
	let multi = engine.multi().clone();
	let single = engine.single().clone();
	let catalog_cache = cache_of(&services.catalog).clone();
	let eventbus: EventBus = services.ioc.resolve::<EventBus>().expect("EventBus must be in TestEngine IoC");

	bootstrap_system_objects(&multi, &single, &catalog_cache, &eventbus, &services.runtime_context)
		.expect("bootstrap must succeed");

	let catalog_api = new_catalog(catalog_cache);
	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id()).expect("admin transaction"),
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(services.runtime_context.clone())),
	);

	let profiler_spans = catalog_api
		.find_series_by_name(
			&mut Transaction::Admin(&mut admin),
			NamespaceId::SYSTEM_METRIC_PROFILER_SPAN,
			"snapshots",
		)
		.expect("lookup")
		.expect("profiler spans snapshots series must exist");
	assert_eq!(profiler_spans.id, SeriesId::PROFILER_SPANS_SNAPSHOTS, "profiler series must use its reserved id");
	assert_eq!(
		profiler_spans.columns.first().expect("ts column").id,
		ColumnId::PROFILER_SPANS_SNAPSHOTS_TS,
		"profiler series columns must use their reserved ids"
	);

	let runtime_memory = catalog_api
		.find_series_by_name(
			&mut Transaction::Admin(&mut admin),
			NamespaceId::SYSTEM_METRIC_RUNTIME_MEMORY,
			"snapshots",
		)
		.expect("lookup")
		.expect("runtime memory snapshots series must exist");
	assert_eq!(runtime_memory.id, SeriesId::RUNTIME_MEMORY_SNAPSHOTS, "runtime series must use its reserved id");

	let namespace = catalog_api
		.create_namespace(
			&mut admin,
			NamespaceToCreate {
				namespace_fragment: None,
				name: "app".to_string(),
				local_name: "app".to_string(),
				parent_id: NamespaceId::ROOT,
				grpc: None,
				token: None,
			},
		)
		.expect("create user namespace");

	let table = catalog_api
		.create_table(
			&mut admin,
			TableToCreate {
				name: Fragment::internal("events"),
				namespace: namespace.id(),
				columns: vec![TableColumnToCreate {
					name: Fragment::internal("id"),
					fragment: Fragment::internal("id"),
					constraint: TypeConstraint::of(ValueType::Int32),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				}],
				primary_key_columns: None,
				partition_by: vec![],
				time: TimeSource::Processing,
				durability: Durability::Persistent,
			},
		)
		.expect("create user table");

	assert_eq!(
		table.id,
		TableId::persistent(16385),
		"first user table must start at the reserved boundary regardless of how many system series exist"
	);
	assert!(
		table.columns[0].id.0 >= 16385,
		"first user column must fall in the user range, got {}",
		table.columns[0].id.0
	);
}
