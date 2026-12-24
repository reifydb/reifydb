// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	commit::{
		loader::CommitLoaderMessage,
		queue::{CommitPull, lsn_through},
	},
	interface::commit::{CommitEntry, Loaded},
};
use reifydb_model::common::CommitVersion;
use reifydb_runtime::actor::context::Context;
use reifydb_value::{byte_size::ByteSize, error::ValueError};
use reifydb_wal::lsn::Lsn;

use crate::control::{
	evictor::EvictorMessage,
	supervisor::{
		FlowSupervisor, FlowSupervisorMessage, SupervisorState, expect_sent_unless_stopping, wake_targets,
	},
};

impl FlowSupervisor {
	pub(crate) fn handle_wake(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		self.queue_position.disarm();
		if state.loading || state.joining || state.stops_in_flight > 0 {
			return;
		}

		let released = self.queue.released();
		let released_version = released.0;
		let done_until = self.engine.done_until();
		let bound = released_version.min(done_until);
		if released_version > done_until {
			let self_ref = ctx.self_ref().clone();
			self.engine.notify_on_mark(
				released_version,
				Box::new(move || {
					let _ = self_ref.send(FlowSupervisorMessage::Wake);
				}),
			);
		}
		if bound <= state.scan_cursor {
			return;
		}

		match self.queue.pull(state.scan_cursor, bound, ByteSize::from_bytes(u64::MAX)) {
			CommitPull::Hit {
				entries,
				advance_to,
				..
			} => self.scan(state, ctx, &entries, advance_to, released),
			CommitPull::Behind {
				covered_from,
			} => self.request_load(state, ctx, bound.min(covered_from)),
		}
	}

	pub(crate) fn request_load(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		bound: CommitVersion,
	) {
		state.loading = true;
		let self_ref = ctx.self_ref().clone();
		let sent = self.loader.send(CommitLoaderMessage::Fetch {
			after: (state.scan_cursor, state.scan_lsn),
			up_to: bound,
			budget: self.load_batch_bytes,
			reply: Box::new(move |outcome| {
				let _ = self_ref.send(FlowSupervisorMessage::Loaded {
					outcome,
				});
			}),
		});
		expect_sent_unless_stopping(ctx, sent, || {
			format!(
				"flow supervisor fell behind the commit queue at version {} but the commit loader is stopped",
				state.scan_cursor.0
			)
		});
	}

	pub(crate) fn handle_loaded(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		outcome: Result<Loaded, ValueError>,
	) {
		state.loading = false;
		let loaded = outcome.unwrap_or_else(|e| {
			panic!("flow supervisor could not load commits after version {}: {e}", state.scan_cursor.0)
		});
		if !state.joining && state.stops_in_flight == 0 && loaded.advance_to > state.scan_cursor {
			self.scan(state, ctx, &loaded.entries, loaded.advance_to, (CommitVersion(0), Lsn::new(0)));
		}
		let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
	}

	fn scan(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		entries: &[Arc<CommitEntry>],
		advance_to: CommitVersion,
		released: (CommitVersion, Lsn),
	) {
		let changed = self.update_tracker(entries);
		self.process_ddl(state, entries, ctx);

		let scan_lease = self.engine.acquire_version_lease(advance_to).unwrap_or_else(|e| {
			panic!(
				"flow supervisor failed to move its scan lease from {} to {}: {e}",
				state.scan_cursor.0, advance_to.0
			)
		});
		state.scan_lease = Some(scan_lease);
		let scanned_from = state.scan_cursor;
		state.scan_lsn = lsn_through(entries, advance_to, state.scan_lsn, released);
		state.scan_cursor = advance_to;
		self.control.store(advance_to);
		self.polled_through.store(advance_to);

		if self.release_due(state) {
			self.release(state, ctx);
			state.last_log_floor_at = self.clock.now();
		}

		let mut targets = wake_targets(&state.wake_sets, &changed);
		targets.extend(state.flows.keys().copied().filter(|flow_id| {
			self.flow_tracker
				.last_commit(*flow_id)
				.is_some_and(|commit| commit > scanned_from && commit <= advance_to)
		}));
		self.flow_tracker.wake_flows(targets);
		if !state.full_wake_armed {
			state.full_wake_armed = true;
			ctx.schedule_once(self.full_wake_interval, || FlowSupervisorMessage::WakeAll);
		}
	}

	pub(crate) fn release_when_idle(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		if state.loading || state.joining || state.stops_in_flight > 0 {
			return;
		}
		if self.release_due(state) {
			self.release(state, ctx);
		}
	}

	fn release_due(&self, state: &SupervisorState) -> bool {
		self.clock.now() - state.last_log_floor_at >= self.checkpoint_max_age
	}

	fn release(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		self.evict_queue(state, ctx);
		self.advance_flow_log_floor(state);
	}

	pub(crate) fn evict_queue(&self, state: &SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		let sent = self.evictor.send(EvictorMessage::Evict {
			scan_cursor: state.scan_cursor,
		});
		expect_sent_unless_stopping(ctx, sent, || {
			format!(
				"flow supervisor could not ask the queue evictor to evict through version {} because the evictor is stopped",
				state.scan_cursor.0
			)
		});
	}
}
