// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	panic::{AssertUnwindSafe, catch_unwind},
	sync::{Arc, atomic::Ordering},
};

use reifydb_core::{
	actors::flow::FlowActorMessage,
	commit::queue::CommitPull,
	interface::{commit::CommitEntry, operator::FlowCheckpoint},
};
use reifydb_flow_async::engine::output_watermark_hold::OutputWatermarkHolds;
use reifydb_model::{
	common::CommitVersion, error::diagnostic::flow::flow_step_panicked, interface::catalog::flow::FlowId,
};
use reifydb_runtime::{actor::context::Context, fatal::describe_payload};
use reifydb_value::error::ValueError;
use tracing::{instrument, warn};

use crate::{
	commit::{
		backfill::{
			BackfillProgress, Snapshot, UpstreamCut, UpstreamWrite, backfill_reads, compute_backfill_piece,
			piece_budget, upstream_write_after,
		},
		committer::FlowSlice,
		merge::{ReadStream, StepScope, StreamRead, UpstreamRead, UpstreamReads, merge},
	},
	control::actor::{DrainBound, FlowActor, FlowActorState, Strike, hold_reads},
	progress::tracker::FlowUpstreams,
};

impl FlowActor {
	pub(crate) fn checkpoint_if_stale(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.committing || state.cursor <= state.durable_cursor {
			return;
		}
		let now = self.clock.now();
		if now - state.last_checkpoint_at < self.checkpoint_max_age {
			return;
		}
		state.last_checkpoint_at = now;
		self.checkpoint_cursor(state, ctx);
	}

	pub(crate) fn checkpoint_cursor(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let advance_to = state.cursor;
		let mut slice = FlowSlice::empty();
		match self.computer.resolved_holds(&mut state.flow_engine, self.flow_id, advance_to) {
			Ok((_, pending)) => slice.combined = pending,
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow checkpoint failed: {e}"));
				return;
			}
		}
		let checkpoint = FlowCheckpoint {
			version: advance_to,
			lsn: state.cursor_lsn,
			head: None,
		};
		match self.computer.unit_checkpoints(self.flow_id, checkpoint) {
			Ok(checkpoints) => slice.checkpoints = checkpoints,
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow checkpoint failed: {e}"));
				return;
			}
		}
		self.dispatch_commit(
			state,
			ctx,
			slice,
			advance_to,
			state.cursor_lsn,
			false,
			OutputWatermarkHolds::new(),
		);
	}

	#[instrument(name = "flow::actor::on_drain", level = "debug", skip_all)]
	pub(crate) fn on_drain(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let woken = self.wake_pending.swap(false, Ordering::SeqCst);
		state.released = self.queue.released();
		let safe = state.released.0.min(self.engine.done_until()).min(self.control.get());
		if state.poisoned || state.committing || state.awaiting_load {
			if woken && !state.poisoned {
				state.drain_after_commit = true;
			}
			return;
		}
		if state.backfilling {
			self.drain_backfill(state, ctx, safe);
			return;
		}
		if state.split.is_some_and(|split| state.cursor >= split.end) {
			state.split = None;
		}
		let bound = match state.split {
			Some(split) if safe.0 > state.cursor.0 + split.span => {
				DrainBound::Capped(CommitVersion(state.cursor.0 + split.span))
			}
			_ => DrainBound::Safe(safe),
		};
		state.read_cache.retain_after(state.cursor);
		state.read_marks.retain(|read_to, _| *read_to > state.cursor);
		if bound.up_to() <= state.cursor {
			if state.released.0 > state.cursor {
				state.waits.begin_bound();
			} else {
				state.waits.end_bound();
			}
			state.backlog = false;
			self.checkpoint_if_stale(state, ctx);
			return;
		}
		state.waits.end_bound();
		let upstreams = self.flow_tracker.upstreams(self.flow_id);
		if !upstreams.is_empty() {
			self.drain_merged(state, ctx, bound, &upstreams);
			return;
		}
		let cursor = state.cursor;
		let Some(read) = self.read_range(state, ctx, cursor, bound.up_to()) else {
			return;
		};
		self.apply_items(state, ctx, &read.items, read.read_to, read.more || bound.is_capped())
	}

	fn drain_backfill(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, safe: CommitVersion) {
		let upstreams = self.flow_tracker.upstreams(self.flow_id);
		let mut snapshot = match state.snapshot.take() {
			Some(snapshot) => snapshot,
			None => {
				let create_snapshot = self
					.create_snapshot
					.lock()
					.as_ref()
					.map(|(version, lease, _)| (*version, lease.clone()));
				let Some((version, lease)) = create_snapshot else {
					panic!("flow {} is backfilling without a create snapshot", self.flow_id.0);
				};
				Snapshot {
					version,
					lsn: self.initial_cursor_lsn,
					lease,
					cuts: HashMap::new(),
				}
			}
		};
		if state.backfill_progress.is_none() {
			if !self.resolve_cuts(state, ctx, safe, &upstreams, &mut snapshot) {
				state.snapshot = Some(snapshot);
				return;
			}

			state.flow_engine.remove_flow(self.flow_id);
			for (member, _) in &self.members {
				state.flow_engine.remove_flow(member.id);
			}
			let mut flow_engine = self.build_flow_engine();
			if let Err(e) = self.register_flow(&mut flow_engine) {
				self.retry_or_poison(
					state,
					ctx,
					Strike::Step,
					format!("flow engine reset before backfill failed: {e}"),
				);
				return;
			}
			state.flow_engine = flow_engine;
			state.hold_cache = None;
			let reads = backfill_reads(&self.flow, &state.flow_engine, &snapshot, &upstreams);
			state.backfill_progress = Some(BackfillProgress::new(reads, piece_budget(&self.engine)));
		}
		let Some(progress) = state.backfill_progress.as_mut() else {
			panic!("flow {} is backfilling without its backfill progress", self.flow_id.0);
		};

		let flow_engine = &mut state.flow_engine;
		let computed = catch_unwind(AssertUnwindSafe(|| {
			compute_backfill_piece(
				&self.engine,
				flow_engine,
				&self.flow,
				&self.members,
				&snapshot,
				progress,
			)
		}))
		.unwrap_or_else(|payload| Err(ValueError(Box::new(flow_step_panicked(describe_payload(&payload))))));
		let (version, lsn) = (snapshot.version, snapshot.lsn);
		match computed {
			Ok((slice, holds)) => {
				state.snapshot = Some(snapshot);
				self.dispatch_commit(state, ctx, slice, version, lsn, true, holds);
			}
			Err(e) => {
				state.backfill_progress = None;
				drop(snapshot);
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow backfill failed: {e}"));
			}
		}
	}

	fn resolve_cuts(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		safe: CommitVersion,
		upstreams: &FlowUpstreams,
		snapshot: &mut Snapshot,
	) -> bool {
		'settle: loop {
			let version = snapshot.version;
			for (producer, views) in upstreams {
				let mut cut = snapshot.cuts.get(producer).copied().unwrap_or(UpstreamCut {
					read_to: version,
					at: None,
				});
				while cut.at.is_none() && cut.read_to < safe {
					let from = cut.read_to;
					let Some(read) = self.read_range(state, ctx, from, safe) else {
						snapshot.cuts.insert(*producer, cut);
						return false;
					};
					match upstream_write_after(&read, from, views, version, |entry| {
						self.first_source_of(*producer, entry)
					}) {
						Some(UpstreamWrite::Before(before)) => cut.at = Some(before),
						Some(UpstreamWrite::Straddles(source)) => {
							self.move_snapshot(snapshot, CommitVersion(source.0));
							continue 'settle;
						}
						None => {}
					}
					cut.read_to = read.read_to;
					if !read.more || read.read_to <= from {
						break;
					}
				}
				if cut.at.is_none()
					&& self.flow_tracker
						.upstream_complete_through(*producer, cut.read_to)
						.is_some_and(|position| position >= version)
				{
					cut.at = Some(cut.read_to);
				}
				snapshot.cuts.insert(*producer, cut);
			}
			return upstreams
				.keys()
				.all(|producer| snapshot.cuts.get(producer).is_some_and(|cut| cut.at.is_some()));
		}
	}

	fn move_snapshot(&self, snapshot: &mut Snapshot, version: CommitVersion) {
		snapshot.lease = match self.engine.acquire_version_lease(version) {
			Ok(lease) => lease,
			Err(e) => panic!(
				"flow {} could not move its create snapshot from {} to {}: {e}",
				self.flow_id.0, snapshot.version.0, version.0
			),
		};
		snapshot.version = version;
		snapshot.cuts.clear();
	}

	#[instrument(name = "flow::actor::drain_merged", level = "trace", skip_all)]
	fn drain_merged(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		bound: DrainBound,
		upstreams: &FlowUpstreams,
	) {
		let safe = bound.up_to();
		let cursor = state.cursor;
		let Some(tables) = self.read_stream(state, ctx, ReadStream::Tables, cursor, safe) else {
			return;
		};
		let mut upstream_reads = UpstreamReads {
			reads: HashMap::with_capacity(upstreams.len()),
		};
		let mut froms: HashMap<FlowId, CommitVersion> = HashMap::with_capacity(upstreams.len());
		for (producer, views) in upstreams {
			if views.is_empty() {
				upstream_reads.reads.insert(
					*producer,
					UpstreamRead {
						views: views.clone(),
						position: self.flow_tracker.upstream_complete_through(*producer, safe),
						read: StreamRead {
							items: Vec::new().into(),
							read_to: safe,
							more: false,
						},
					},
				);
				continue;
			}
			let from = state.view_cursors.get(producer).copied().unwrap_or(cursor).max(cursor);
			let Some(read) = self.read_stream(state, ctx, ReadStream::Upstream(*producer), from, safe)
			else {
				hold_reads(state, cursor, tables, upstream_reads, &froms);
				return;
			};
			froms.insert(*producer, from);
			let mut upstream = UpstreamRead {
				views: views.clone(),
				position: None,
				read,
			};
			while upstream.needs_extension(cursor) {
				let Some(next) = self.read_range(state, ctx, upstream.read.read_to, safe) else {
					upstream_reads.reads.insert(*producer, upstream);
					hold_reads(state, cursor, tables, upstream_reads, &froms);
					return;
				};
				upstream.read.items = upstream
					.read
					.items
					.iter()
					.chain(next.items.iter())
					.cloned()
					.collect::<Vec<_>>()
					.into();
				upstream.read.read_to = next.read_to;
				upstream.read.more = next.more;
			}
			upstream.position =
				self.flow_tracker.upstream_complete_through(*producer, upstream.read.read_to);
			upstream_reads.reads.insert(*producer, upstream);
		}
		state.held_reads.clear();
		if upstream_reads.reads.iter().any(|(producer, upstream)| {
			self.flow_tracker.last_commit(*producer).is_some_and(|commit| {
				upstream.position.is_none_or(|position| position < commit.min(safe))
			})
		}) {
			state.waits.begin_completion();
		} else {
			state.waits.end_completion();
		}
		let source_objects = Arc::clone(&state.source_objects);
		let scope = StepScope {
			source_objects: &source_objects,
		};
		let mut merged = merge(cursor, &tables, &upstream_reads.reads, &scope);
		merged.more |= bound.is_capped();
		if merged.target <= cursor || !merged.more {
			let mut lagging: Vec<FlowId> = upstream_reads
				.reads
				.iter()
				.filter(|(_, upstream)| upstream.position.is_none_or(|position| position < safe))
				.map(|(producer, _)| *producer)
				.filter(|producer| state.asked.get(producer).is_none_or(|asked| *asked < safe))
				.collect();
			lagging.sort_unstable();
			for producer in &lagging {
				state.asked.insert(*producer, safe);
			}
			if !lagging.is_empty() {
				self.flow_tracker.wake_flows_now(lagging);
			}
		}
		if merged.target <= cursor {
			if upstream_reads
				.reads
				.values()
				.any(|upstream| upstream.position.is_none_or(|position| position < safe))
			{
				state.waits.begin_upstream();
			} else {
				state.waits.end_upstream();
			}
			let moved = self.advance_view_cursors(state, &upstream_reads, cursor);
			if moved && merged.more {
				let _ = ctx.self_ref().send(FlowActorMessage::Drain);
			} else {
				if upstream_reads.reads.keys().any(|producer| {
					self.flow_tracker.last_commit(*producer).is_some_and(|commit| commit > safe)
				}) {
					ctx.schedule_once(self.wake_coalesce, || FlowActorMessage::Drain);
				}
				self.checkpoint_if_stale(state, ctx);
			}
			return;
		}
		state.waits.end_upstream();
		state.backlog = merged.more;
		let step = self.compute_step(state, &merged.items, merged.target, merged.more);
		self.apply_step(state, ctx, step, Some(&upstream_reads));
	}

	#[instrument(name = "flow::actor::read_range", level = "trace", skip_all)]
	fn read_range(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		from: CommitVersion,
		up_to: CommitVersion,
	) -> Option<StreamRead> {
		if let Some(read) = state.read_cache.get(from, up_to) {
			return Some(read);
		}
		match self.queue.pull(from, up_to, self.pull_batch_bytes) {
			CommitPull::Hit {
				entries,
				advance_to,
				more,
			} => {
				state.mark_read(from, &entries, advance_to);
				let items = state.read_cache.insert(from, entries, advance_to);
				Some(StreamRead {
					items,
					read_to: advance_to,
					more,
				})
			}
			CommitPull::Behind {
				covered_from,
			} => {
				self.request_load(state, ctx, from, up_to.min(covered_from));
				None
			}
		}
	}

	#[instrument(name = "flow::actor::read_stream", level = "trace", skip_all)]
	fn read_stream(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		stream: ReadStream,
		from: CommitVersion,
		up_to: CommitVersion,
	) -> Option<StreamRead> {
		if let Some(read) = state.held_reads.take(stream, from, up_to) {
			return Some(read);
		}
		self.read_range(state, ctx, from, up_to)
	}

	pub(crate) fn advance_view_cursors(
		&self,
		state: &mut FlowActorState,
		reads: &UpstreamReads,
		advance_to: CommitVersion,
	) -> bool {
		let mut moved = false;
		for (producer, next) in reads.cursors_after(advance_to) {
			let current = state.view_cursors.entry(producer).or_insert(state.cursor);
			if next > *current {
				*current = next;
				moved = true;
			}
		}
		moved
	}

	fn apply_items(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		items: &[Arc<CommitEntry>],
		advance_to: CommitVersion,
		more: bool,
	) {
		state.backlog = more;
		let step = self.compute_step(state, items, advance_to, more);
		self.apply_step(state, ctx, step, None);
	}
}
