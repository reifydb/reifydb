// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod run;
pub(crate) mod runtime;

use std::{any::Any, sync::Arc};

use reifydb_engine_api::engine::StandardEngine;
use reifydb_value::{params::Params, value::identity::IdentityId};

use crate::{
	engine::{run::QueryRun, runtime::EngineRuntimeImpl},
	vm::{executor::Executor, services::Services},
};

pub trait EngineInternals {
	fn services(&self) -> Arc<Services>;

	fn executor(&self) -> Executor;

	fn begin_admin_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun;

	fn begin_command_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun;

	fn begin_query_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun;
}

fn executor_of(engine: &StandardEngine) -> &Executor {
	let runtime: &dyn Any = engine.runtime();
	&runtime.downcast_ref::<EngineRuntimeImpl>()
		.expect("the engine handle wraps the runtime of this crate")
		.executor
}

impl EngineInternals for StandardEngine {
	#[inline]
	fn services(&self) -> Arc<Services> {
		executor_of(self).services().clone()
	}

	#[inline]
	fn executor(&self) -> Executor {
		executor_of(self).clone()
	}

	fn begin_admin_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun {
		let executor = self.executor();
		match self.admin_run_transaction(identity, rql) {
			Ok(transaction) => QueryRun::new(executor, transaction, rql, params),
			Err(refused) => QueryRun::ended(executor, refused),
		}
	}

	fn begin_command_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun {
		let executor = self.executor();
		match self.command_run_transaction(identity, rql) {
			Ok(transaction) => QueryRun::new(executor, transaction, rql, params),
			Err(refused) => QueryRun::ended(executor, refused),
		}
	}

	fn begin_query_run(&self, identity: IdentityId, rql: &str, params: Params) -> QueryRun {
		let executor = self.executor();
		match self.query_run_transaction(identity, rql) {
			Ok(transaction) => QueryRun::new(executor, transaction, rql, params),
			Err(refused) => QueryRun::ended(executor, refused),
		}
	}
}
