// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod accessors;
pub(crate) mod execute;
pub mod run;
pub mod runtime;
pub(crate) mod transaction;

use std::{
	ops::Deref,
	sync::{Arc, atomic::AtomicBool},
};

use reifydb_auth::service::AuthEngine;
use reifydb_catalog_api::{
	catalog::Catalog,
	vtable::{operator_library::OperatorLibrary, user::registry::UserVTableRegistry},
};
use reifydb_core::{event::EventBus, interface::WithEventBus, util::ioc::IocContainer};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::{context::RuntimeContext, shutdown::Shutdown};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_transaction_api::{
	dictionary::DictionaryAllocatorRegistry,
	interceptor::factory::InterceptorFactory,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{engine::runtime::EngineRuntime, flow_lineage::ViewLineage};

pub struct StandardEngine(Arc<Inner>);

impl WithEventBus for StandardEngine {
	fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}
}

impl AuthEngine for StandardEngine {
	fn begin_admin(&self) -> Result<AdminTransaction, ValueError> {
		let system = IdentityId::system();
		StandardEngine::begin_admin(self, system)
	}

	fn begin_query(&self) -> Result<QueryTransaction, ValueError> {
		let system = IdentityId::system();
		StandardEngine::begin_query(self, system)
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
	interceptors: Arc<InterceptorFactory>,
	catalog: Catalog,
	operator_library: OperatorLibrary,
	operator_state: OperatorStore,
	dictionary_allocators: DictionaryAllocatorRegistry,
	ioc: IocContainer,
	runtime_context: RuntimeContext,
	routines: Routines,
	view_lineage: ViewLineage,
	virtual_table_registry: UserVTableRegistry,
	runtime: Arc<dyn EngineRuntime>,
	read_only: AtomicBool,
	shutting_down: AtomicBool,
}

pub struct EngineParts {
	pub multi: MultiTransaction,
	pub single: SingleTransaction,
	pub event_bus: EventBus,
	pub interceptors: Arc<InterceptorFactory>,
	pub catalog: Catalog,
	pub operator_library: OperatorLibrary,
	pub operator_state: OperatorStore,
	pub dictionary_allocators: DictionaryAllocatorRegistry,
	pub ioc: IocContainer,
	pub runtime_context: RuntimeContext,
	pub routines: Routines,
	pub view_lineage: ViewLineage,
	pub virtual_table_registry: UserVTableRegistry,
}

impl StandardEngine {
	pub fn new(parts: EngineParts, runtime: Arc<dyn EngineRuntime>) -> Self {
		Self(Arc::new(Inner {
			multi: parts.multi,
			single: parts.single,
			event_bus: parts.event_bus,
			interceptors: parts.interceptors,
			catalog: parts.catalog,
			operator_library: parts.operator_library,
			operator_state: parts.operator_state,
			dictionary_allocators: parts.dictionary_allocators,
			ioc: parts.ioc,
			runtime_context: parts.runtime_context,
			routines: parts.routines,
			view_lineage: parts.view_lineage,
			virtual_table_registry: parts.virtual_table_registry,
			runtime,
			read_only: AtomicBool::new(false),
			shutting_down: AtomicBool::new(false),
		}))
	}
}

impl Shutdown for StandardEngine {
	fn shutdown(&self) -> Result<(), ValueError> {
		self.interceptors.clear_late();
		self.ioc.clear();
		self.virtual_table_registry.clear();
		self.multi().clear_flush_floor();
		self.runtime.shutdown();
		Ok(())
	}
}
