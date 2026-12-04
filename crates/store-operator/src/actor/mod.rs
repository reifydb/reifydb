// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod range_evict;
pub mod resident_evict;
pub mod resident_flush;

use std::sync::Arc;

use reifydb_runtime::{actor::mailbox::ActorRef, sync::mutex::Mutex};

#[derive(Default)]
pub enum Waker<M> {
	#[default]
	Silent,
	Spawned(ActorRef<M>),
	Recording(Arc<Mutex<Vec<M>>>),
}

impl<M> Clone for Waker<M> {
	fn clone(&self) -> Self {
		match self {
			Waker::Silent => Waker::Silent,
			Waker::Spawned(actor) => Waker::Spawned(actor.clone()),
			Waker::Recording(seen) => Waker::Recording(Arc::clone(seen)),
		}
	}
}

impl<M> Waker<M> {
	pub fn recording() -> (Self, Arc<Mutex<Vec<M>>>) {
		let seen = Arc::new(Mutex::new(Vec::new()));
		(Waker::Recording(Arc::clone(&seen)), seen)
	}
}

impl<M: Send> Waker<M> {
	pub fn wake(&self, message: M) {
		match self {
			Waker::Silent => {}
			Waker::Spawned(actor) => {
				let _ = actor.send(message);
			}
			Waker::Recording(seen) => seen.lock().push(message),
		}
	}
}

#[cfg(test)]
mod tests;
