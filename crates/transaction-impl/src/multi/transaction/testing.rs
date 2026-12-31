// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::EventBus;
use reifydb_model::{common::CommitVersion, testing::ProfileConfig};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{
		clock::{Clock, MockClock},
		rng::Rng,
	},
	version_epoch::VersionEpoch,
};
use reifydb_store_multi::MultiStore;

use crate::{
	multi::transaction::MultiTransactionImpl,
	wal::{memory_wal, replay},
};

impl MultiTransactionImpl {
	pub fn testing() -> Self {
		let actor_system = ActorSystem::testing(Clock::testing());
		let spawner = actor_system.spawner();
		actor_system.detach();
		let multi_store = MultiStore::testing_memory_on(spawner.clone(), spawner.clock().clone());
		let event_bus = EventBus::new(&spawner);

		let config = Arc::new(ProfileConfig);
		let clock = Clock::Mock(MockClock::from_millis(1000));
		let wal = memory_wal(clock.clone()).expect("failed to create testing commit log");
		let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));

		Self::new(
			multi_store,
			event_bus,
			spawner,
			clock,
			VersionEpoch::new(),
			Rng::seeded(42),
			config,
			wal,
			recovery,
		)
		.expect("failed to create testing MultiTransactionImpl")
	}
}
