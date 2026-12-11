// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod accessors;
pub(crate) mod execute;
pub(crate) mod transaction;

use std::{
	ops::Deref,
	sync::{Arc, atomic::AtomicBool},
};

use reifydb_auth::service::AuthEngine;
use reifydb_catalog::{
	catalog::Catalog,
	completeness::CompletenessWriterRef,
	interceptor::CatalogCacheInterceptor,
	metrics::storage::metrics::MetricsReader,
	vtable::system::operator_libary::{OperatorLibrary, OperatorLibraryEventListener},
};
use reifydb_core::{actors::flow::FlowWriterRegistry, event::EventBus, interface::WithEventBus};
use reifydb_runtime::{context::transaction::TransactionContext, shutdown::Shutdown};
use reifydb_store_operator::store::OperatorStore;
use reifydb_store_single::SingleStore;
use reifydb_transaction::{
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	interceptor::{factory::InterceptorFactory, interceptors::Interceptors},
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	queue::{interceptor::QueueSchedulingInterceptor, wake::QueueWakeRegistry},
	row_sequence::interceptor::RowSequenceDropInterceptor,
	transaction::operation::completeness::CompletenessWriterImpl,
	vm::{executor::Executor, plan_cache::PlanCacheListener, services::EngineConfig},
};

pub struct StandardEngine(Arc<Inner>);

impl WithEventBus for StandardEngine {
	fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}
}

impl AuthEngine for StandardEngine {
	fn begin_admin(&self) -> Result<AdminTransaction, ValueError> {
		StandardEngine::begin_admin(self, IdentityId::system())
	}

	fn begin_query(&self) -> Result<QueryTransaction, ValueError> {
		StandardEngine::begin_query(self, IdentityId::system())
	}

	fn catalog(&self) -> Catalog {
		StandardEngine::catalog(self)
	}
}

impl Clone for StandardEngine {
	fn clone(&self) -> Self {
		Self(self.0.clone())
	}
}

impl Deref for StandardEngine {
	type Target = Inner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

pub struct Inner {
	multi: MultiTransaction,
	single: SingleTransaction,
	event_bus: EventBus,
	executor: Executor,
	interceptors: Arc<InterceptorFactory>,
	catalog: Catalog,
	operator_library: OperatorLibrary,
	operator_state: OperatorStore,
	dictionary_allocators: DictionaryAllocatorRegistry,
	read_only: AtomicBool,
	shutting_down: AtomicBool,
}

impl StandardEngine {
	pub fn new(
		multi: MultiTransaction,
		single: SingleTransaction,
		event_bus: EventBus,
		interceptors: InterceptorFactory,
		catalog: Catalog,
		config: EngineConfig,
	) -> Self {
		let operator_library = OperatorLibrary::new();

		let listener = OperatorLibraryEventListener::new(operator_library.clone());
		event_bus.register(listener);

		let metrics_store = config
			.ioc
			.resolve::<SingleStore>()
			.expect("SingleStore must be registered in IocContainer for metrics");
		let metrics_reader = MetricsReader::new(
			Arc::new(TransactionContext::system(config.runtime_context.clone())),
			metrics_store,
		);

		let operator_state = config
			.ioc
			.resolve::<OperatorStore>()
			.expect("OperatorStore must be registered in IocContainer");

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

		let executor = Executor::new(catalog.clone(), config, operator_library.clone(), metrics_reader);
		event_bus.register(PlanCacheListener::new(executor.services().compiler.clone()));

		Self(Arc::new(Inner {
			multi,
			single,
			event_bus,
			executor,
			interceptors,
			catalog,
			operator_library,
			operator_state,
			dictionary_allocators,
			read_only: AtomicBool::new(false),
			shutting_down: AtomicBool::new(false),
		}))
	}
}

impl Shutdown for StandardEngine {
	fn shutdown(&self) -> Result<(), ValueError> {
		self.interceptors.clear_late();
		self.executor.ioc.clear();
		self.executor.virtual_table_registry.clear();
		self.multi().store().clear_flush_floor();
		#[cfg(not(reifydb_single_threaded))]
		if let Some(registry) = self.executor.remote_registry.as_ref() {
			registry.shutdown();
		}
		Ok(())
	}
}
