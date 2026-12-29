// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{Arc, atomic::Ordering},
	thread, time,
	time::Duration,
};

use crate::actor::system::host::{ActorId, ActorSystem};

const IDLE_POLL: Duration = Duration::from_millis(1);

pub(crate) struct Probe {
	name: String,
	idle: Arc<dyn Fn() -> bool + Send + Sync>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StillBusy {
	pub actors: Vec<String>,
}

impl ActorSystem {
	pub(crate) fn register_probe(&self, id: ActorId, name: String, idle: Arc<dyn Fn() -> bool + Send + Sync>) {
		self.inner.probes.lock().insert(
			id,
			Probe {
				name,
				idle,
			},
		);
	}

	pub(crate) fn note_wake(&self) {
		self.inner.wakes.fetch_add(1, Ordering::AcqRel);
	}

	pub fn wait_until_idle(&self, within: Duration) -> Result<(), StillBusy> {
		let deadline = time::Instant::now() + within;
		loop {
			let before = self.wakes();
			let actors = self.busy();
			if actors.is_empty() && self.wakes() == before {
				return Ok(());
			}
			if time::Instant::now() >= deadline {
				return Err(StillBusy {
					actors,
				});
			}
			thread::sleep(IDLE_POLL);
		}
	}

	fn wakes(&self) -> u64 {
		let own = self.inner.wakes.load(Ordering::Acquire);
		let children = self.inner.children.lock().clone();
		children.iter().fold(own, |sum, child| sum.wrapping_add(child.wakes()))
	}

	fn busy(&self) -> Vec<String> {
		let mut actors: Vec<String> = self
			.inner
			.probes
			.lock()
			.values()
			.filter(|probe| !(probe.idle)())
			.map(|probe| probe.name.clone())
			.collect();
		let children = self.inner.children.lock().clone();
		for child in &children {
			actors.extend(child.busy());
		}
		actors
	}
}
