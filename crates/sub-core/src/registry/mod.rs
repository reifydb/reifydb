// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, mem, sync::Arc};

use dashmap::DashMap;
use reifydb_codec::{frame::Frame, wire::RawChangePayload};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::{context::clock::Clock, sync::mutex::Mutex};
use reifydb_transaction::staged::{StagedBatch, StagedCommit};
use reifydb_value::{
	error::Diagnostic,
	value::{duration::Duration, uuid::Uuid7},
};
use tokio::sync::Notify;
use tracing::{debug, warn};

use crate::wire_sink::{ChangeDelivery, WireSink};

mod delivery;

const WARMING_COMMITS_MAX: usize = 1_024;

pub type ConnectionId = Uuid7;

type ChangeGroup<S> = (ConnectionId, <S as WireSink>::Format, Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>);

enum CloseCause {
	Requested,
	EncodingFailed,
	Terminated(Diagnostic),
}

#[derive(Debug)]
pub enum PromoteResult {
	Promoted(usize),
	Overflowed,
	NotWarming,
	NotFound,
}

struct EphemeralSubscriptionState<S: WireSink> {
	connection_id: ConnectionId,
	format: S::Format,
	remote: bool,
	warming: Option<WarmingBuffer>,
	pending: EphemeralSubscriptionPending,
}

struct ConnectionState<S: WireSink> {
	sink: S,
	dead: bool,
	ephemeral_subscription_ids: Vec<EphemeralSubscriptionId>,
}

struct FlushGate {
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

	fn on_flush(&mut self, now: i64) {
		self.first_pending_at = None;
		self.last_sent_at = Some(now);
	}
}

struct WarmingBuffer {
	commits: Vec<StagedCommit>,
	overflowed: bool,
}

impl WarmingBuffer {
	fn new() -> Self {
		Self {
			commits: Vec::new(),
			overflowed: false,
		}
	}

	fn push(&mut self, commit: StagedCommit) {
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

struct EphemeralSubscriptionPending {
	commits: Vec<StagedCommit>,
	gate: FlushGate,
}

impl EphemeralSubscriptionPending {
	fn new(linger: Duration, throttle: Duration) -> Self {
		Self {
			commits: Vec::new(),
			gate: FlushGate::new(throttle, linger),
		}
	}

	fn push(&mut self, commit: StagedCommit, now: i64) {
		self.gate.on_pending(now);
		self.commits.push(commit);
	}

	fn ready(&self, now: i64) -> bool {
		!self.commits.is_empty() && self.gate.ready(now)
	}

	fn remaining_millis(&self, now: i64) -> i64 {
		self.gate.remaining_millis(now)
	}
}

pub struct EphemeralSubscriptionRegistry<S: WireSink> {
	ephemeral_subscriptions: DashMap<EphemeralSubscriptionId, EphemeralSubscriptionState<S>>,
	connections: DashMap<ConnectionId, ConnectionState<S>>,
	clock: Clock,
	wakers: Mutex<Vec<Arc<Notify>>>,
	ended: Mutex<Vec<EphemeralSubscriptionId>>,
}

impl<S: WireSink> EphemeralSubscriptionRegistry<S> {
	pub fn new(clock: Clock) -> Self {
		Self {
			ephemeral_subscriptions: DashMap::new(),
			connections: DashMap::new(),
			clock,
			wakers: Mutex::new(Vec::new()),
			ended: Mutex::new(Vec::new()),
		}
	}

	#[allow(clippy::too_many_arguments)]
	pub fn ephemeral_subscribe(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		connection_id: ConnectionId,
		sink: S,
		format: S::Format,
		warming: bool,
		throttle: Duration,
		linger: Duration,
	) {
		self.insert(
			ephemeral_subscription_id,
			connection_id,
			sink,
			EphemeralSubscriptionState {
				connection_id,
				format,
				remote: false,
				warming: warming.then(WarmingBuffer::new),
				pending: EphemeralSubscriptionPending::new(linger, throttle),
			},
		);
		debug!(
			"Registered subscription {} for connection {} (warming={})",
			ephemeral_subscription_id, connection_id, warming
		);
	}

	pub fn ephemeral_subscribe_remote(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		connection_id: ConnectionId,
		sink: S,
		format: S::Format,
	) {
		self.insert(
			ephemeral_subscription_id,
			connection_id,
			sink,
			EphemeralSubscriptionState {
				connection_id,
				format,
				remote: true,
				warming: None,
				pending: EphemeralSubscriptionPending::new(Duration::zero(), Duration::zero()),
			},
		);
		debug!("Registered remote subscription {} for connection {}", ephemeral_subscription_id, connection_id);
	}

	#[inline]
	fn insert(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		connection_id: ConnectionId,
		sink: S,
		state: EphemeralSubscriptionState<S>,
	) {
		self.ephemeral_subscriptions.insert(ephemeral_subscription_id, state);
		self.connections
			.entry(connection_id)
			.or_insert_with(|| ConnectionState {
				sink,
				dead: false,
				ephemeral_subscription_ids: Vec::new(),
			})
			.ephemeral_subscription_ids
			.push(ephemeral_subscription_id);
	}

	pub fn promote_to_live(&self, ephemeral_subscription_id: EphemeralSubscriptionId) -> PromoteResult {
		let count = {
			let Some(mut state) = self.ephemeral_subscriptions.get_mut(&ephemeral_subscription_id) else {
				return PromoteResult::NotFound;
			};
			let Some(warming) = state.warming.take() else {
				return PromoteResult::NotWarming;
			};
			if warming.overflowed {
				return PromoteResult::Overflowed;
			}
			let now = self.clock.now().to_millis();
			let count = warming.commits.len();
			for commit in warming.commits {
				state.pending.push(commit, now);
			}
			count
		};
		self.wake();
		PromoteResult::Promoted(count)
	}

	pub fn push_frames(&self, ephemeral_subscription_id: EphemeralSubscriptionId, frames: Vec<Frame>) -> bool {
		let Some(commit) = frames.into_iter().map(StagedBatch::from_frame).collect::<Option<StagedCommit>>()
		else {
			warn!("Remote change for {} has a frame without an op, closing it", ephemeral_subscription_id);
			return false;
		};
		{
			let Some(mut state) = self.ephemeral_subscriptions.get_mut(&ephemeral_subscription_id) else {
				return false;
			};
			state.pending.push(commit, self.clock.now().to_millis());
		}
		self.wake();
		true
	}

	pub fn push_payload(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		payload: RawChangePayload,
	) -> bool {
		match payload.into_frames() {
			Ok(frames) => self.push_frames(ephemeral_subscription_id, frames),
			Err(e) => {
				warn!(
					"Failed to decode remote change for {}, closing it: {}",
					ephemeral_subscription_id, e
				);
				false
			}
		}
	}

	pub fn close(&self, ephemeral_subscription_id: EphemeralSubscriptionId) -> bool {
		self.end(ephemeral_subscription_id, CloseCause::Requested)
	}

	#[inline]
	fn end(&self, ephemeral_subscription_id: EphemeralSubscriptionId, cause: CloseCause) -> bool {
		let Some((_, state)) = self.ephemeral_subscriptions.remove(&ephemeral_subscription_id) else {
			return false;
		};
		if !state.remote && !matches!(cause, CloseCause::Requested) {
			self.ended.lock().push(ephemeral_subscription_id);
		}
		let Some(sink) = self.detach(state.connection_id, ephemeral_subscription_id) else {
			return true;
		};
		let reason = match cause {
			CloseCause::Requested => {
				let commits = state.pending.commits;
				if !commits.is_empty() {
					let _ = sink
						.send_change(state.format, vec![(ephemeral_subscription_id, commits)]);
				}
				None
			}
			CloseCause::EncodingFailed => None,
			CloseCause::Terminated(diagnostic) => Some(diagnostic),
		};
		let _ = sink.send_ephemeral_subscription_closed(ephemeral_subscription_id, reason);
		debug!("Closed subscription {}", ephemeral_subscription_id);
		true
	}

	#[inline]
	fn detach(&self, connection_id: ConnectionId, ephemeral_subscription_id: EphemeralSubscriptionId) -> Option<S> {
		let (sink, emptied) = {
			let mut connection = self.connections.get_mut(&connection_id)?;
			connection.ephemeral_subscription_ids.retain(|id| *id != ephemeral_subscription_id);
			let sink = (!connection.dead).then(|| connection.sink.clone());
			(sink, connection.ephemeral_subscription_ids.is_empty())
		};
		if emptied {
			self.connections.remove(&connection_id);
		}
		sink
	}

	pub fn ephemeral_unsubscribe(&self, ephemeral_subscription_id: EphemeralSubscriptionId) -> bool {
		let Some((_, state)) = self.ephemeral_subscriptions.remove(&ephemeral_subscription_id) else {
			return false;
		};
		let _ = self.detach(state.connection_id, ephemeral_subscription_id);
		debug!("Unsubscribed subscription {}", ephemeral_subscription_id);
		true
	}

	pub fn ephemeral_unsubscribe_owned(
		&self,
		connection_id: ConnectionId,
		ephemeral_subscription_ids: &[EphemeralSubscriptionId],
	) -> Vec<EphemeralSubscriptionId> {
		let mut removed = Vec::new();
		for ephemeral_subscription_id in ephemeral_subscription_ids {
			let remote = match self.ephemeral_subscriptions.get(ephemeral_subscription_id) {
				Some(state) if state.connection_id == connection_id => state.remote,
				_ => continue,
			};
			if self.ephemeral_unsubscribe(*ephemeral_subscription_id) && !remote {
				removed.push(*ephemeral_subscription_id);
			}
		}
		removed
	}

	pub fn connection_of(&self, ephemeral_subscription_id: &EphemeralSubscriptionId) -> Option<ConnectionId> {
		self.ephemeral_subscriptions.get(ephemeral_subscription_id).map(|state| state.connection_id)
	}

	pub fn cleanup_connection(&self, connection_id: ConnectionId) -> Vec<EphemeralSubscriptionId> {
		let Some((_, connection)) = self.connections.remove(&connection_id) else {
			return Vec::new();
		};
		let mut local = Vec::with_capacity(connection.ephemeral_subscription_ids.len());
		for ephemeral_subscription_id in connection.ephemeral_subscription_ids {
			if let Some((_, state)) = self.ephemeral_subscriptions.remove(&ephemeral_subscription_id)
				&& !state.remote
			{
				local.push(ephemeral_subscription_id);
			}
		}
		debug!("Cleaned up subscriptions for disconnected connection {}", connection_id);
		local
	}

	pub fn close_all(&self) {
		self.ephemeral_subscriptions.clear();
		self.connections.clear();
	}

	#[inline]
	fn wake(&self) {
		for waker in self.wakers.lock().iter() {
			waker.notify_one();
		}
	}

	#[inline]
	fn dead_connections(&self) -> HashSet<ConnectionId> {
		self.connections
			.iter()
			.filter(|connection| connection.dead)
			.map(|connection| *connection.key())
			.collect()
	}

	#[inline]
	fn flush_due(&self, now: i64, next_deadline: &mut Option<i64>) {
		let dead = self.dead_connections();
		let mut groups: Vec<ChangeGroup<S>> = Vec::new();
		for mut entry in self.ephemeral_subscriptions.iter_mut() {
			let ephemeral_subscription_id = *entry.key();
			let state = entry.value_mut();
			if state.warming.is_some() || state.pending.commits.is_empty() {
				continue;
			}
			if dead.contains(&state.connection_id) {
				state.pending.commits.clear();
				continue;
			}
			if !state.pending.ready(now) {
				let remaining = state.pending.remaining_millis(now);
				*next_deadline = Some(next_deadline.map_or(remaining, |d| d.min(remaining)));
				continue;
			}
			let commits = mem::take(&mut state.pending.commits);
			state.pending.gate.on_flush(now);
			match groups.iter_mut().find(|(connection_id, format, _)| {
				*connection_id == state.connection_id && *format == state.format
			}) {
				Some((_, _, entries)) => entries.push((ephemeral_subscription_id, commits)),
				None => groups.push((
					state.connection_id,
					state.format,
					vec![(ephemeral_subscription_id, commits)],
				)),
			}
		}

		for (connection_id, format, entries) in groups {
			let Some(sink) = self.connections.get(&connection_id).map(|connection| connection.sink.clone())
			else {
				continue;
			};
			match sink.send_change(format, entries) {
				ChangeDelivery::Delivered {
					failed,
				} => {
					for ephemeral_subscription_id in failed {
						self.end(ephemeral_subscription_id, CloseCause::EncodingFailed);
					}
				}
				ChangeDelivery::Disconnected => self.mark_dead(connection_id),
			}
		}
	}

	#[inline]
	fn mark_dead(&self, connection_id: ConnectionId) {
		let ephemeral_subscription_ids = {
			let Some(mut connection) = self.connections.get_mut(&connection_id) else {
				return;
			};
			connection.dead = true;
			connection.ephemeral_subscription_ids.clone()
		};
		for ephemeral_subscription_id in ephemeral_subscription_ids {
			if let Some(mut state) = self.ephemeral_subscriptions.get_mut(&ephemeral_subscription_id) {
				state.pending.commits.clear();
			}
		}
		debug!("Connection {} push channel closed; its subscriptions wait for cleanup", connection_id);
	}
}
