// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine::{function::default_in_process_functions, procedure::default_in_process_procedures};
use reifydb_runtime::context::{clock::Clock, spawner::Spawner, transaction::TransactionContext};

use super::*;

impl Services {
	pub(crate) fn testing() -> Arc<Self> {
		let store = SingleStore::testing_memory();

		let routines_builder = Routines::builder();
		let routines_builder = default_in_process_functions(routines_builder);
		let routines_builder = default_in_process_procedures(routines_builder);
		let routines = routines_builder.configure();

		let services = Self::new(
			Catalog::testing(),
			EngineConfig {
				runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
				routines,
				transforms: Transforms::empty(),
				block_encodings: BlockEncodings::empty(),
				ioc: IocContainer::new(),
				auth_registry: Arc::new(AuthenticationRegistry::default()),
				#[cfg(not(reifydb_single_threaded))]
				remote_registry: None,
			},
			OperatorLibrary::new(),
			MetricsReader::new(
				Arc::new(TransactionContext::system(
					RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
				)),
				store,
			),
		);
		Arc::new(services)
	}
}
