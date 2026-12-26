// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Debug, Default)]
pub struct StopSignal(Option<Arc<AtomicBool>>);

impl StopSignal {
	pub fn new() -> Self {
		Self(Some(Arc::new(AtomicBool::new(false))))
	}

	pub fn never() -> Self {
		Self(None)
	}

	pub fn stop(&self) {
		if let Some(stopped) = &self.0 {
			stopped.store(true, Ordering::Relaxed);
		}
	}

	pub fn is_stopped(&self) -> bool {
		self.0.as_ref().is_some_and(|stopped| stopped.load(Ordering::Relaxed))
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
