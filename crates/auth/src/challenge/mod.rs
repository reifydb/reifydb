// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, time::Duration as StdDuration};

use reifydb_runtime::{
	context::{
		clock::{Clock, Instant},
		rng::Rng,
	},
	sync::rwlock::RwLock,
};
use reifydb_value::value::{duration::Duration, identity::IdentityId};
use uuid::Builder;

const SWEEP_AT_MIN: usize = 1024;

struct ChallengeEntry {
	pub caller: IdentityId,
	pub identifier: String,
	pub method: String,
	pub payload: HashMap<String, String>,
	pub pending_public_key: Option<String>,
	pub created_at: Instant,
}

pub struct ChallengeInfo {
	pub caller: IdentityId,
	pub identifier: String,
	pub method: String,
	pub payload: HashMap<String, String>,
	pub pending_public_key: Option<String>,
}

#[derive(Default)]
struct Challenges {
	by_id: HashMap<String, ChallengeEntry>,
	sweep_at: usize,
}

impl Challenges {
	fn drop_expired(&mut self, ttl: StdDuration) {
		self.by_id.retain(|_, entry| entry.created_at.elapsed() <= ttl);
		self.sweep_at = (self.by_id.len() * 2).max(SWEEP_AT_MIN);
	}
}

pub struct ChallengeStore {
	entries: RwLock<Challenges>,
	ttl: Duration,
}

impl ChallengeStore {
	pub fn new(ttl: Duration) -> Self {
		Self {
			entries: RwLock::new(Challenges::default()),
			ttl,
		}
	}

	pub fn create(
		&self,
		caller: IdentityId,
		identifier: String,
		method: String,
		payload: HashMap<String, String>,
		pending_public_key: Option<String>,
		clock: &Clock,
		rng: &Rng,
	) -> String {
		let millis =
			u64::try_from(clock.now().to_millis()).expect("system clock is never before the Unix epoch");
		let random_bytes = rng.infra_bytes_10();
		let challenge_id = Builder::from_unix_timestamp_millis(millis, &random_bytes).into_uuid().to_string();
		let entry = ChallengeEntry {
			caller,
			identifier,
			method,
			payload,
			pending_public_key,
			created_at: clock.instant(),
		};
		let mut entries = self.entries.write();
		if entries.by_id.len() >= entries.sweep_at {
			entries.drop_expired(self.ttl.to_std());
		}
		entries.by_id.insert(challenge_id.clone(), entry);
		challenge_id
	}

	pub fn consume(&self, challenge_id: &str) -> Option<ChallengeInfo> {
		let mut entries = self.entries.write();
		let entry = entries.by_id.remove(challenge_id)?;

		if entry.created_at.elapsed() > self.ttl.to_std() {
			return None;
		}

		Some(ChallengeInfo {
			caller: entry.caller,
			identifier: entry.identifier,
			method: entry.method,
			payload: entry.payload,
			pending_public_key: entry.pending_public_key,
		})
	}

	pub fn cleanup_expired(&self) {
		self.entries.write().drop_expired(self.ttl.to_std());
	}
}

#[cfg(test)]
mod tests;
