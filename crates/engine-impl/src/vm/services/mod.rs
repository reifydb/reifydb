// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog_api::{
	catalog::Catalog,
	vtable::{operator_library::OperatorLibrary, user::registry::UserVTableRegistry},
};
use reifydb_core::{event::catalog::CatalogStamp, util::ioc::IocContainer};
use reifydb_engine_api::flow_lineage::ViewLineage;
use reifydb_policy::cache::PolicyCache;
use reifydb_routine_abi::{Procedure, registry::Routines};
use reifydb_rql_plan::compile::RqlCompiler;
use reifydb_runtime::{context::RuntimeContext, sleep::Sleeper};
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::sumtype::VariantRef;

#[cfg(not(reifydb_single_threaded))]
use crate::remote::RemoteRegistry;

pub type CompilerFactory = fn(Catalog, Routines, CatalogStamp) -> Arc<dyn RqlCompiler>;

pub struct EngineConfig {
	pub compiler: CompilerFactory,
	pub runtime_context: RuntimeContext,
	pub routines: Routines,
	pub block_encodings: BlockEncodings,
	pub ioc: IocContainer,
	pub auth_registry: Arc<AuthenticationRegistry>,
	pub sleeper: Arc<dyn Sleeper>,
	#[cfg(not(reifydb_single_threaded))]
	pub remote_registry: Option<RemoteRegistry>,
}

pub struct Services {
	pub catalog: Catalog,
	pub runtime_context: RuntimeContext,
	pub catalog_stamp: CatalogStamp,
	pub compiler: Arc<dyn RqlCompiler>,
	pub policies: PolicyCache,
	pub routines: Routines,
	pub block_encodings: BlockEncodings,
	pub operators: OperatorLibrary,
	pub virtual_table_registry: UserVTableRegistry,
	pub ioc: IocContainer,
	pub auth_registry: Arc<AuthenticationRegistry>,
	pub sleeper: Arc<dyn Sleeper>,
	pub view_lineage: ViewLineage,
	#[cfg(not(reifydb_single_threaded))]
	pub remote_registry: Option<RemoteRegistry>,
}

impl Services {
	pub fn new(catalog: Catalog, config: EngineConfig, operator_store: OperatorLibrary) -> Self {
		let catalog_stamp = CatalogStamp::new();
		let compiler = (config.compiler)(catalog.clone(), config.routines.clone(), catalog_stamp.clone());
		config.ioc.register_service(compiler.clone());
		Self {
			compiler,
			policies: PolicyCache::new(catalog_stamp.clone()),
			catalog_stamp,
			catalog,
			runtime_context: config.runtime_context,
			routines: config.routines,
			block_encodings: config.block_encodings,
			operators: operator_store,
			virtual_table_registry: UserVTableRegistry::new(),
			ioc: config.ioc,
			auth_registry: config.auth_registry,
			sleeper: config.sleeper,
			view_lineage: ViewLineage::default(),
			#[cfg(not(reifydb_single_threaded))]
			remote_registry: config.remote_registry,
		}
	}

	pub fn get_handlers(&self, txn: &mut Transaction<'_>, variant: VariantRef) -> Vec<Arc<dyn Procedure>> {
		self.routines.get_handlers(&self.catalog, txn, variant)
	}

	pub fn get_procedure(&self, name: &str) -> Option<Arc<dyn Procedure>> {
		self.routines.get_procedure(name)
	}
}

#[cfg(test)]
mod tests;
