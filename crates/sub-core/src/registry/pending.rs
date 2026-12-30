// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::value::duration::Duration;

use crate::registry::merge::MergedCommit;

const WARMING_COMMITS_MAX: usize = 1_024;

pub(crate) struct FlushGate {
	throttle_millis: i64,
	linger_millis: i64,
	first_pending_at: Option<i64>,
	last_sent_at: Option<i64>,
}

impl FlushGate {
	fn new(throttle: Duration, linger: Duration) -> Self {
		Self {
			throttle_millis: throttle.to_std().as_millis() as i64,
			linger_millis: linger.to_std().as_millis() as i64,
			first_pending_at: None,
			last_sent_at: None,
		}
	}

	fn on_pending(&mut self, now: i64) {
		if self.first_pending_at.is_none() {
			self.first_pending_at = Some(now);
		}
	}

	fn on_cancelled(&mut self) {
		self.first_pending_at = None;
	}

	fn throttle_ok(&self, now: i64) -> bool {
		match self.last_sent_at {
			None => true,
			Some(prev) => now.saturating_sub(prev) >= self.throttle_millis,
		}
	}

	fn linger_ok(&self, now: i64) -> bool {
		match self.first_pending_at {
			None => false,
			Some(first) => now.saturating_sub(first) >= self.linger_millis,
		}
	}

	fn ready(&self, now: i64) -> bool {
		self.linger_ok(now) && self.throttle_ok(now)
	}

	fn remaining_millis(&self, now: i64) -> i64 {
		let linger_left = match self.first_pending_at {
			None => i64::MAX,
			Some(first) => self.linger_millis.saturating_sub(now.saturating_sub(first)),
		};
		let throttle_left = match self.last_sent_at {
			None => 0,
			Some(prev) => self.throttle_millis.saturating_sub(now.saturating_sub(prev)),
		};
		linger_left.max(throttle_left)
	}

	pub(crate) fn on_flush(&mut self, now: i64) {
		self.first_pending_at = None;
		self.last_sent_at = Some(now);
	}
}

pub(crate) struct WarmingBuffer {
	pub(crate) commits: Vec<StagedCommit>,
	pub(crate) overflowed: bool,
}

impl WarmingBuffer {
	pub(crate) fn new() -> Self {
		Self {
			commits: Vec::new(),
			overflowed: false,
		}
	}

	pub(crate) fn push(&mut self, commit: StagedCommit) {
		if self.overflowed {
			return;
		}
		if self.commits.len() >= WARMING_COMMITS_MAX {
			self.overflowed = true;
			self.commits.clear();
			return;
		}
		self.commits.push(commit);
	}
}

pub(crate) struct EphemeralSubscriptionPending {
	pub(crate) commits: Vec<MergedCommit>,
	pub(crate) gate: FlushGate,
}

impl EphemeralSubscriptionPending {
	pub(crate) fn new(linger: Duration, throttle: Duration) -> Self {
		Self {
			commits: Vec::new(),
			gate: FlushGate::new(throttle, linger),
		}
	}

	pub(crate) fn push(&mut self, commit: StagedCommit, now: i64) {
		self.gate.on_pending(now);
		let refused = match self.commits.last_mut() {
			Some(last) => last.merge(commit).err(),
			None => Some(commit),
		};
		match refused {
			Some(commit) => self.commits.push(MergedCommit::new(commit)),
			None => _ = self.commits.pop_if(|last| last.is_empty()),
		}
		if self.commits.is_empty() {
			self.gate.on_cancelled();
		}
	}

	pub(crate) fn take(&mut self) -> Vec<StagedCommit> {
		mem::take(&mut self.commits).into_iter().map(MergedCommit::into_commit).collect()
	}

	pub(crate) fn ready(&self, now: i64) -> bool {
		!self.commits.is_empty() && self.gate.ready(now)
	}

	pub(crate) fn remaining_millis(&self, now: i64) -> i64 {
		self.gate.remaining_millis(now)
	}
}
