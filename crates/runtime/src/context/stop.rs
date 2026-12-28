// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::sync::atomic::{AtomicU8, Ordering};

const STOP: u8 = 0b001;
const SAVING: u8 = 0b010;
const LASTING: u8 = 0b100;

#[derive(Clone, Debug, Default)]
pub struct StopSignal(Option<Arc<AtomicU8>>);

impl StopSignal {
	pub fn new() -> Self {
		Self(Some(Arc::new(AtomicU8::new(0))))
	}

	pub fn never() -> Self {
		Self(None)
	}

	pub fn stop(&self) -> bool {
		self.0.as_ref().is_some_and(|state| state.fetch_or(STOP, Ordering::Relaxed) & !STOP == 0)
	}

	pub fn start_saving(&self) -> bool {
		self.start(SAVING)
	}

	pub fn start_lasting_save(&self) -> bool {
		self.start(LASTING)
	}

	pub fn new_attempt(&self) -> Self {
		if let Some(state) = &self.0 {
			state.fetch_and(!SAVING, Ordering::Relaxed);
		}
		self.clone()
	}

	pub fn is_stopped(&self) -> bool {
		self.0.as_ref().is_some_and(|state| state.load(Ordering::Relaxed) == STOP)
	}

	fn start(&self, save: u8) -> bool {
		self.0.as_ref().is_none_or(|state| {
			match state.compare_exchange(0, save, Ordering::Relaxed, Ordering::Relaxed) {
				Ok(_) => true,
				Err(STOP) => false,
				Err(_) => {
					state.fetch_or(save, Ordering::Relaxed);
					true
				}
			}
		})
	}
}

#[cfg(not(reifydb_single_threaded))]
pub(crate) struct StopOnDrop(pub(crate) StopSignal);

#[cfg(not(reifydb_single_threaded))]
impl Drop for StopOnDrop {
	fn drop(&mut self) {
		self.0.stop();
	}
}
