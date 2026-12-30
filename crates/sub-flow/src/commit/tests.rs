// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_core::wal::lsn::Lsn;
use reifydb_flow_async::transaction::substrate::operator_section;
use reifydb_model::actors::pending::Pending;
use reifydb_runtime::actor::system::ActorSpawner;
use reifydb_store_api::operator::{store::OperatorStore, types::classify_slice};
use reifydb_store_operator::{
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring, OperatorPersistentConfig},
	flush::FlushProbe,
	persistent::PersistentTier,
	store::buffered_disk_operator_store,
};
use reifydb_value::value::duration::Duration;

static LSN: AtomicU64 = AtomicU64::new(0);

pub(crate) fn next_lsn() -> Lsn {
	Lsn::new(LSN.fetch_add(1, Ordering::Relaxed) + 1)
}

pub(crate) fn buffered_store(spawner: &ActorSpawner, persistent: OperatorPersistentConfig) -> OperatorStore {
	buffered_disk_operator_store(
		BufferedDiskConfig {
			buffer: BufferLimits::default(),
			flush_interval: Duration::from_seconds_const(300),
			..BufferedDiskConfig::default()
		},
		BufferedDiskWiring {
			persistent,
			spawner: spawner.clone(),
			hooks: FlushProbe::Off,
		},
	)
}

pub(crate) fn sqlite_store(spawner: &ActorSpawner) -> (OperatorStore, impl Sized + use<>) {
	let (tier, guard) = PersistentTier::sqlite_in_memory();
	(buffered_store(spawner, OperatorPersistentConfig::opened(tier)), guard)
}

pub(crate) fn persist(store: &OperatorStore, pending: &Pending) {
	let (slice, sizes) = operator_section(store, pending, &[], &[]).unwrap();
	store.apply_batch_with_checkpoints(&classify_slice(&slice, &sizes), &[], &[], &slice.forgets, Some(next_lsn()))
		.unwrap();
}
