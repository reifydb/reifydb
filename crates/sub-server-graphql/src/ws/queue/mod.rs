// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_runtime::{
	context::clock::{Clock, Instant},
	sync::mutex::Mutex,
};
use reifydb_sub_core::registry::merge::MergedCommit;
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{error::Diagnostic, value::duration::Duration};
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueLimits {
	pub rows_max: usize,
	pub wait_max: Duration,
}

impl Default for QueueLimits {
	fn default() -> Self {
		Self {
			rows_max: 10_000,
			wait_max: Duration::from_seconds(30).unwrap(),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum SubscriptionEnd {
	Closed,
	Ended(Diagnostic),
	TooSlow,
}

#[derive(Debug)]
pub enum Queued {
	Commit(StagedCommit),
	End(SubscriptionEnd),
}

struct Waiting {
	since: Instant,
	commit: MergedCommit,
}

struct QueueState {
	waiting: VecDeque<Waiting>,
	in_work: Option<Instant>,
	end: Option<SubscriptionEnd>,
}

#[derive(Clone)]
pub struct ChangeQueue {
	state: Arc<Mutex<QueueState>>,
	ready: Arc<Notify>,
	limits: QueueLimits,
	clock: Clock,
}

impl ChangeQueue {
	pub fn new(limits: QueueLimits, clock: Clock) -> Self {
		Self {
			state: Arc::new(Mutex::new(QueueState {
				waiting: VecDeque::new(),
				in_work: None,
				end: None,
			})),
			ready: Arc::new(Notify::new()),
			limits,
			clock,
		}
	}

	pub fn push(&self, commits: Vec<StagedCommit>) -> bool {
		let mut state = self.state.lock();
		if state.end.is_some() {
			return false;
		}
		let alone = state.waiting.is_empty() && commits.len() == 1;
		let since = self.clock.instant();
		for commit in commits {
			state.add(commit, since.clone());
		}
		let fits = alone || state.fits(self.limits.rows_max);
		drop(state);
		match fits {
			true => self.ready.notify_one(),
			false => self.end(SubscriptionEnd::TooSlow),
		}
		fits
	}

	pub fn end(&self, end: SubscriptionEnd) {
		let mut state = self.state.lock();
		if state.end.is_none() {
			state.end = Some(end);
			state.waiting.clear();
		}
		drop(state);
		self.ready.notify_one();
	}

	pub async fn next(&self) -> Queued {
		loop {
			if let Some(queued) = self.take() {
				return queued;
			}
			self.ready.notified().await;
		}
	}

	fn take(&self) -> Option<Queued> {
		let mut state = self.state.lock();
		if let Some(end) = &state.end {
			return Some(Queued::End(end.clone()));
		}
		let next = state.waiting.pop_front()?;
		state.in_work = Some(next.since);
		Some(Queued::Commit(next.commit.into_commit()))
	}

	pub fn sent(&self) {
		self.state.lock().in_work = None;
	}

	pub fn is_overdue(&self) -> bool {
		let state = self.state.lock();
		let oldest = state.in_work.as_ref().or(state.waiting.front().map(|waiting| &waiting.since));
		state.end.is_none() && oldest.is_some_and(|since| since.elapsed() > self.limits.wait_max.to_std())
	}
}

impl QueueState {
	fn add(&mut self, commit: StagedCommit, since: Instant) {
		let refused = match self.waiting.back_mut() {
			Some(last) => last.commit.merge(commit).err(),
			None => Some(commit),
		};
		match refused {
			Some(commit) => self.waiting.push_back(Waiting {
				since,
				commit: MergedCommit::new(commit),
			}),
			None if self.waiting.back().is_some_and(|last| last.commit.is_empty()) => {
				self.waiting.pop_back();
			}
			None => {}
		}
	}

	fn fits(&self, rows_max: usize) -> bool {
		self.waiting.iter().map(|waiting| waiting.commit.rows()).sum::<usize>() <= rows_max
	}
}

#[cfg(test)]
mod tests;
