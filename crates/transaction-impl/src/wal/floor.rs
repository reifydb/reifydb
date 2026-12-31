// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_core::{
	interface::{commit::CommitFloor, store::WalFloorCheckpoint},
	wal::{WalRecord, lsn::Lsn, sync::WalMode},
};
use reifydb_runtime::actor::{
	context::Context,
	mailbox::SendError,
	system::{ActorConfig, ActorSpawner},
	traits::{Actor, Directive},
};
use reifydb_value::error::ValueError;
use reifydb_wal::log_floor::LogFloor;

use crate::wal::{
	CommitDevice, CommitWalImpl, FloorAdvancer, FloorKick, FloorTarget, WalCommitFloor, WalFloorCheckpointer,
};

impl WalFloorCheckpoint for WalFloorCheckpointer {
	fn make_durable(&self, through: Lsn) -> Result<(), ValueError> {
		if self.wal.durable() >= Some(through) {
			return Ok(());
		}
		let durable = self.wal.sync().unwrap_or_else(|err| {
			panic!(
				"commit log failed to flush for the {} checkpoint at lsn {}: {err}",
				self.floor.name(),
				through.as_u64()
			)
		});
		assert!(
			self.wal.mode() == WalMode::Off || durable >= Some(through),
			"the commit log is synced only through {durable:?} but the {} checkpoint needs lsn {}, so the store \
			 would save records a crash takes out of the log",
			self.floor.name(),
			through.as_u64()
		);
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.floor.advance(through).unwrap_or_else(|err| {
			panic!(
				"commit log floor {} failed to advance to lsn {}: {err}",
				self.floor.name(),
				through.as_u64()
			)
		});
		self.wal.gc().unwrap_or_else(|err| {
			panic!(
				"commit log gc failed after log floor {} reached lsn {}: {err}",
				self.floor.name(),
				through.as_u64()
			)
		});
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(self.wal.durable())
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(self.wal.appended())
	}
}

impl WalCommitFloor {
	pub(crate) fn spawn(
		wal: CommitWalImpl,
		floor: LogFloor<WalRecord, CommitDevice>,
		spawner: &ActorSpawner,
	) -> Self {
		let target = Arc::new(FloorTarget {
			wal,
			floor,
			requested: AtomicU64::new(0),
		});
		let handle = spawner.spawn_wal(
			"flow-floor-advancer",
			FloorAdvancer {
				target: target.clone(),
			},
		);
		Self {
			target,
			advancer: handle.actor_ref().clone(),
			spawner: spawner.clone(),
		}
	}
}

impl CommitFloor for WalCommitFloor {
	fn position(&self) -> Option<Lsn> {
		self.target.floor.position()
	}

	fn advance(&self, lsn: Lsn) {
		self.target.requested.fetch_max(lsn.as_u64(), Ordering::SeqCst);
		match self.advancer.send(FloorKick) {
			Ok(()) | Err(SendError::Full(_)) => {}
			Err(SendError::Closed(_)) => {
				let shutting_down =
					self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
				assert!(
					shutting_down,
					"the {} floor advancer is gone while the system is running, so the flow log floor \
					 never moves again and the commit log grows without bound",
					self.target.floor.name()
				);
			}
		}
	}
}

impl FloorTarget {
	fn advance_to(&self, lsn: Lsn) {
		let Some(target) = self.wal.durable().map(|durable| durable.min(lsn)) else {
			return;
		};
		if self.floor.position().is_some_and(|held| target <= held) {
			return;
		}
		self.floor.advance(target).unwrap_or_else(|err| {
			panic!(
				"commit log floor {} failed to advance to lsn {}: {err}",
				self.floor.name(),
				target.as_u64()
			)
		});
		self.wal.gc().unwrap_or_else(|err| {
			panic!(
				"commit log gc failed after log floor {} reached lsn {}: {err}",
				self.floor.name(),
				target.as_u64()
			)
		});
	}
}

impl Actor for FloorAdvancer {
	type State = ();
	type Message = FloorKick;

	fn init(&self, _ctx: &Context<FloorKick>) {}

	fn handle(&self, _state: &mut (), _msg: FloorKick, _ctx: &Context<FloorKick>) -> Directive {
		self.target.advance_to(Lsn::new(self.target.requested.load(Ordering::SeqCst)));
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(1)
	}
}
