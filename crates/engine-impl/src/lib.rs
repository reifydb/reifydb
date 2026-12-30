// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use std::sync::Arc;

use reifydb_catalog_api::{
	catalog::Catalog,
	completeness::CompletenessWriterRef,
	interceptor::CatalogCacheInterceptor,
	vtable::operator_library::{OperatorLibrary, OperatorLibraryEventListener},
};
use reifydb_core::{actors::flow::FlowWriterRegistry, event::EventBus};
use reifydb_engine_api::{
	engine::{EngineParts, StandardEngine},
	queue::wake::QueueWakeRegistry,
};
use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_transaction_api::{
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	interceptor::{factory::InterceptorFactory, interceptors::Interceptors},
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
};

use crate::{
	engine::runtime::EngineRuntimeImpl,
	queue::interceptor::QueueSchedulingInterceptor,
	row_sequence::interceptor::RowSequenceDropInterceptor,
	transaction::operation::completeness::CompletenessWriterImpl,
	vm::{executor::Executor, plan_cache::PlanCacheListener, services::EngineConfig},
};

pub mod backfill;
pub mod bulk_insert;
pub mod engine;
pub mod environment;
pub mod flow_sync;
pub mod partition;
pub mod policy;
mod query_floor;
pub mod queue;
#[cfg(not(reifydb_single_threaded))]
pub mod remote;
pub mod row_sequence;
pub mod run_tests;
pub mod session;
pub mod transaction;
pub mod vm;

pub fn new_engine(
	multi: MultiTransaction,
	single: SingleTransaction,
	event_bus: EventBus,
	interceptors: InterceptorFactory,
	catalog: Catalog,
	config: EngineConfig,
) -> StandardEngine {
	let operator_library = OperatorLibrary::new();

	let listener = OperatorLibraryEventListener::new(operator_library.clone());
	event_bus.register(listener);

	let operator_state =
		config.ioc.resolve::<OperatorStore>().expect("OperatorStore must be registered in IocContainer");

	let catalog_for_interceptor = catalog.clone();
	interceptors.add_late(Arc::new(move |interceptors: &mut Interceptors| {
		interceptors.pre_publish.add(Arc::new(CatalogCacheInterceptor::new(&catalog_for_interceptor)));
	}));

	let queue_wake = config.ioc.try_resolve::<QueueWakeRegistry>().unwrap_or_else(|| {
		let registry = QueueWakeRegistry::new();
		config.ioc.register_service(registry.clone());
		registry
	});

	if config.ioc.try_resolve::<FlowWriterRegistry>().is_none() {
		config.ioc.register_service(FlowWriterRegistry::new());
	}

	let completeness: CompletenessWriterRef =
		Arc::new(CompletenessWriterImpl::new(catalog.clone(), config.runtime_context.clock.clone()));
	config.ioc.register_service::<CompletenessWriterRef>(completeness);

	let single_for_interceptor = single.clone();
	let wake_for_interceptor = queue_wake.clone();
	let clock_for_interceptor = config.runtime_context.clock.clone();
	let ctx_for_interceptor = Arc::new(TransactionContext::system(config.runtime_context.clone()));
	interceptors.add_late(Arc::new(move |interceptors: &mut Interceptors| {
		interceptors.post_commit.add(Arc::new(QueueSchedulingInterceptor::new(
			ctx_for_interceptor.clone(),
			single_for_interceptor.clone(),
			wake_for_interceptor.clone(),
			clock_for_interceptor.clone(),
		)));
	}));

	let catalog_for_row_sequences = catalog.clone();
	let single_for_row_sequences = single.clone();
	let ctx_for_row_sequences = Arc::new(TransactionContext::system(config.runtime_context.clone()));
	interceptors.add_late(Arc::new(move |interceptors: &mut Interceptors| {
		interceptors.post_commit.add(Arc::new(RowSequenceDropInterceptor::new(
			catalog_for_row_sequences.clone(),
			single_for_row_sequences.clone(),
			ctx_for_row_sequences.clone(),
		)));
	}));

	let interceptors = Arc::new(interceptors);

	let dictionary_allocators = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
		Arc::new(TransactionContext::system(config.runtime_context.clone())),
		single.clone(),
	)));

	let executor = Executor::new(catalog.clone(), config, operator_library.clone());
	let services = executor.services().clone();
	event_bus.register(PlanCacheListener::new(
		services.catalog_stamp.clone(),
		services.compiler.clone(),
		services.policies.clone(),
	));

	StandardEngine::new(
		EngineParts {
			multi,
			single,
			event_bus,
			interceptors,
			catalog,
			operator_library,
			operator_state,
			dictionary_allocators,
			ioc: services.ioc.clone(),
			runtime_context: services.runtime_context.clone(),
			routines: services.routines.clone(),
			view_lineage: services.view_lineage.clone(),
			virtual_table_registry: services.virtual_table_registry.clone(),
		},
		Arc::new(EngineRuntimeImpl::new(executor)),
	)
}

pub struct EngineVersion;

impl HasVersion for EngineVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Query execution and processing engine module".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
