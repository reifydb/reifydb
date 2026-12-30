// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_impl::testing_catalog;
use reifydb_engine_api::flow_check::{FlowRegistrationCheck, FlowRegistrationCheckRef};
use reifydb_model::flow::dag::FlowDag;
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_rql_compiler::compiler::Compiler;
use reifydb_runtime::{
	context::{clock::Clock, spawner::Spawner},
	sleep::ClockSleeper,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use super::*;

struct AcceptAnyFlow;

impl FlowRegistrationCheck for AcceptAnyFlow {
	fn check(&self, _txn: &mut AdminTransaction, _dag: &FlowDag) -> Result<(), ValueError> {
		Ok(())
	}
}

impl Services {
	pub(crate) fn testing() -> Arc<Self> {
		let routines_builder = Routines::builder();
		let routines_builder = in_process_functions_default(routines_builder);
		let routines_builder = in_process_procedures_default(routines_builder);
		let routines = routines_builder.configure();
		let ioc = IocContainer::new();
		ioc.register_service::<FlowRegistrationCheckRef>(Arc::new(AcceptAnyFlow));

		let services = Self::new(
			testing_catalog(),
			EngineConfig {
				compiler: Compiler::shared,
				runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
				routines,
				block_encodings: BlockEncodings::empty(),
				ioc,
				auth_registry: Arc::new(AuthenticationRegistry::default()),
				sleeper: Arc::new(ClockSleeper::new(Clock::Real)),
				#[cfg(not(reifydb_single_threaded))]
				remote_registry: None,
			},
			OperatorLibrary::new(),
		);
		Arc::new(services)
	}
}
