// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	common::CommitVersion,
	lifecycle::{
		class::{Floor, FloorTerm, LifecycleClass},
		floor::ConsumerPositions,
	},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::version_epoch::{EpochSeconds, VersionEpoch};
use reifydb_value::{
	reifydb_assertions,
	value::{datetime::DateTime, duration::Duration},
};

pub trait FloorSource: Send + Sync + 'static {
	fn query_done_until(&self) -> CommitVersion;

	fn lease_min(&self) -> CommitVersion;

	fn consumer_position(&self) -> CommitVersion;
}

pub struct FloorResolver {
	source: Arc<dyn FloorSource>,
	epoch: VersionEpoch,
}

impl FloorResolver {
	pub fn new(source: Arc<dyn FloorSource>, epoch: VersionEpoch) -> Self {
		Self {
			source,
			epoch,
		}
	}

	pub fn expiry_cutoff(&self, now: DateTime, ttl: Duration) -> Option<CommitVersion> {
		let expires_before = now.checked_sub(ttl)?;
		self.epoch.version_at_or_before(EpochSeconds::from_datetime(expires_before)).map(CommitVersion)
	}

	pub fn row_expiry_floor(&self, now: DateTime, ttl: Duration) -> Option<DateTime> {
		now.checked_sub(ttl)?.checked_add(Duration::from_nanoseconds_const(1))
	}

	pub fn term(&self, term: FloorTerm, now: DateTime, ttl: Option<Duration>) -> Option<Floor> {
		match term {
			FloorTerm::RowExpiry => self.row_expiry_floor(now, ttl?).map(Floor::Instant),
			FloorTerm::Horizon => self.expiry_cutoff(now, ttl?).map(Floor::Version),
			FloorTerm::QueryDoneUntil => Some(Floor::Version(self.source.query_done_until())),
			FloorTerm::LeaseMin => Some(Floor::Version(self.source.lease_min())),
			FloorTerm::ConsumerPosition => Some(Floor::Version(self.source.consumer_position())),
		}
	}

	pub fn cutoff(&self, class: LifecycleClass, now: DateTime, ttl: Option<Duration>) -> Option<Floor> {
		self.cutoff_with_binding(class, now, ttl).map(|(floor, _)| floor)
	}

	pub fn cutoff_with_binding(
		&self,
		class: LifecycleClass,
		now: DateTime,
		ttl: Option<Duration>,
	) -> Option<(Floor, FloorTerm)> {
		let mut floor: Option<(Floor, FloorTerm)> = None;
		for term in class.floor_terms() {
			let resolved = self.term(*term, now, ttl)?;
			floor = Some(match floor {
				Some((current, binding)) => {
					reifydb_assertions! {
						assert!(
							current.is_same_domain(&resolved),
							"class {class} mixes a version floor with an instant floor; a min \
							 across domains is meaningless and would silently pick whichever \
							 raw integer happened to be smaller"
						);
					}
					match current.monotonic_key() <= resolved.monotonic_key() {
						true => (current, binding),
						false => (resolved, *term),
					}
				}
				None => (resolved, *term),
			});
		}
		floor
	}
}

pub struct EngineFloors {
	engine: StandardEngine,
}

impl EngineFloors {
	pub fn new(engine: StandardEngine) -> Self {
		Self {
			engine,
		}
	}
}

impl FloorSource for EngineFloors {
	fn query_done_until(&self) -> CommitVersion {
		self.engine.query_done_until()
	}

	fn lease_min(&self) -> CommitVersion {
		self.engine.multi().leases().active_min().unwrap_or(CommitVersion(u64::MAX))
	}

	fn consumer_position(&self) -> CommitVersion {
		let running = self
			.engine
			.ioc()
			.try_resolve::<Arc<dyn ConsumerPositions>>()
			.and_then(|positions| positions.position_min())
			.unwrap_or(CommitVersion(u64::MAX));
		let saved = self
			.engine
			.saved_lookup_floor()
			.unwrap_or_else(|e| panic!("lifecycle cannot read the saved lookup positions: {e}"))
			.unwrap_or(CommitVersion(u64::MAX));
		running.min(saved)
	}
}

#[cfg(test)]
mod tests;
