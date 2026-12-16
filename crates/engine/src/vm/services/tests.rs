// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_runtime::{
	context::{clock::Clock, spawner::Spawner},
	sleep::ClockSleeper,
};

use super::*;

impl Services {
	pub(crate) fn testing() -> Arc<Self> {
		let routines_builder = Routines::builder();
		let routines_builder = in_process_functions_default(routines_builder);
		let routines_builder = in_process_procedures_default(routines_builder);
		let routines = routines_builder.configure();

		let services = Self::new(
			Catalog::testing(),
			EngineConfig {
				runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
				routines,
				block_encodings: BlockEncodings::empty(),
				ioc: IocContainer::new(),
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
