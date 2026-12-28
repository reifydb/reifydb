// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Deref, thread};

use crate::actor::system::{ActorSystem, JoinError};

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
fn stop(system: &ActorSystem) -> Result<(), JoinError> {
	system.stop_and_release()
}

#[cfg(any(reifydb_single_threaded, reifydb_dst, reifydb_loom))]
fn stop(system: &ActorSystem) -> Result<(), JoinError> {
	system.shutdown();
	system.join()
}

#[must_use]
#[derive(Debug)]
pub struct TestingSystem(Option<ActorSystem>);

impl TestingSystem {
	pub(super) fn new(system: ActorSystem) -> Self {
		Self(Some(system))
	}

	pub fn stop(&self) -> Result<(), JoinError> {
		stop(self)
	}

	pub fn detach(mut self) {
		let system = self.0.take();
		if cfg!(any(reifydb_dst, reifydb_single_threaded)) {
			mem::forget(system);
		}
	}
}

impl Deref for TestingSystem {
	type Target = ActorSystem;

	fn deref(&self) -> &ActorSystem {
		self.0.as_ref().expect("only detach takes the system, and it consumes the owner")
	}
}

impl Drop for TestingSystem {
	fn drop(&mut self) {
		let Some(system) = self.0.take() else {
			return;
		};
		let stopped = stop(&system);
		if !thread::panicking() {
			stopped.expect("testing actors must stop when their system is dropped");
		}
	}
}
