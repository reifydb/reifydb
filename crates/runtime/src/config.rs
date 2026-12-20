// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

#[cfg(not(target_arch = "wasm32"))]
use crate::tls::TlsConfig;
use crate::{
	context::{
		clock::{Clock, MockClock},
		rng::Rng,
	},
	fatal::FatalConfig,
};

pub struct RuntimeConfig<K> {
	pub clock: Clock,
	pub rng: Rng,
	pub fatal: FatalConfig,
	pub schedule: Option<u64>,
	#[cfg(not(target_arch = "wasm32"))]
	pub tls: TlsConfig,
	kind: PhantomData<fn() -> K>,
}

impl<K> Clone for RuntimeConfig<K> {
	fn clone(&self) -> Self {
		Self {
			clock: self.clock.clone(),
			rng: self.rng.clone(),
			fatal: self.fatal.clone(),
			schedule: self.schedule,
			#[cfg(not(target_arch = "wasm32"))]
			tls: self.tls.clone(),
			kind: PhantomData,
		}
	}
}

impl<K> Default for RuntimeConfig<K> {
	fn default() -> Self {
		Self {
			#[cfg(not(reifydb_dst))]
			clock: Clock::Real,
			#[cfg(reifydb_dst)]
			clock: Clock::Mock(MockClock::from_millis(0)),
			rng: Rng::default(),
			fatal: FatalConfig::default(),
			schedule: None,
			#[cfg(not(target_arch = "wasm32"))]
			tls: TlsConfig::default(),
			kind: PhantomData,
		}
	}
}

impl<K> RuntimeConfig<K> {
	pub fn seeded(mut self, seed: u64) -> Self {
		self.clock = Clock::Mock(MockClock::from_millis(seed));
		self.rng = Rng::seeded(seed);
		self
	}

	pub fn fatal(mut self, config: FatalConfig) -> Self {
		self.fatal = config;
		self
	}

	pub fn clock(mut self, clock: Clock) -> Self {
		self.clock = clock;
		self
	}

	pub fn schedule(mut self, seed: u64) -> Self {
		self.schedule = Some(seed);
		self
	}

	#[cfg(not(target_arch = "wasm32"))]
	pub fn tls(mut self, config: TlsConfig) -> Self {
		self.tls = config;
		self
	}
}
