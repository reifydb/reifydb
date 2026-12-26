// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem::take,
	panic::{AssertUnwindSafe, catch_unwind},
	sync::Arc,
};

use reifydb_core::{
	actors::flow::FlowActorMessage,
	commit::loader::{CommitLoaderMessage, CommitLoaderReply},
	interface::commit::{CommitEntry, Loaded},
};
use reifydb_flow_async::engine::output_watermark_hold::OutputWatermarkHolds;
use reifydb_model::{common::CommitVersion, error::diagnostic::flow::flow_step_panicked};
use reifydb_runtime::{actor::context::Context, fatal::describe_payload};
use reifydb_transaction::error::TransactionError;
use reifydb_value::{error::ValueError, reifydb_assertions};
use reifydb_wal::lsn::Lsn;
use tracing::{debug, instrument, warn};

use crate::{
	commit::{
		backfill::BackfillProgress,
		committer::{CommitterMessage, FlowSlice, SliceCommitReply},
		merge::UpstreamReads,
		slice::{SliceCursor, SliceStep},
	},
	control::actor::{CommitWait, FlowActor, FlowActorState, Split, Strike},
	progress::tracker::FoldShape,
};

impl FlowActor {
	pub(crate) fn compute_step(
		&self,
		state: &mut FlowActorState,
		items: &[Arc<CommitEntry>],
		advance_to: CommitVersion,
		more: bool,
	) -> Result<SliceStep, ValueError> {
		let lsn = state.read_lsn(advance_to);
		let computer = self.lookup_computer(state);
		state.flow_engine.scan_expired_rows(!state.backfilling);
		let fold_shape = self.flow_tracker.fold_shape(self.flow_id);
		let step = catch_unwind(AssertUnwindSafe(|| {
			computer.compute_pulled(
				&mut state.flow_engine,
				items,
				SliceCursor {
					flow_id: self.flow_id,
					source_objects: &state.source_objects,
					completeness_objects: state.completeness_objects.as_deref(),
					cursor: state.cursor,
					lsn,
					released: state.released,
					durable_cursor: state.durable_cursor,
					fold_shape,
				},
				advance_to,
				more,
				&self.config,
				&mut state.hold_cache,
			)
		}))
		.unwrap_or_else(|payload| Err(ValueError(Box::new(flow_step_panicked(describe_payload(&payload))))));
		if let Ok(SliceStep::Commit {
			slice,
			..
		}) = &step && fold_shape == FoldShape::Collapsed
			&& let Some(last) = slice.source
		{
			self.record_fold(state, items, last);
		}
		step
	}

	pub(crate) fn apply_step(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		step: Result<SliceStep, ValueError>,
		reads: Option<&UpstreamReads>,
	) {
		match step {
			Ok(SliceStep::Skip {
				advance_to,
				lsn,
				more,
				holds,
			}) => {
				state.step_retry_count = 0;
				state.flow_engine.accept_source_watermarks(false);
				if let Some(reads) = reads {
					self.advance_view_cursors(state, reads, advance_to);
				}
				state.cursor = advance_to;
				state.cursor_lsn = lsn;
				for hold in holds {
					self.substrate.output_watermarks.publish(
						hold.object,
						hold.output_watermark,
						advance_to,
					);
				}
				self.move_lookup_lease(state);
				self.publish_position(advance_to);
				self.request_row_scan(state, ctx);
				self.request_cell_scan(state, ctx);
				if more {
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
				} else {
					self.checkpoint_if_stale(state, ctx);
				}
			}
			Ok(SliceStep::Commit {
				slice,
				advance_to,
				lsn,
				more,
				holds,
			}) => {
				state.pending_view_cursors =
					reads.map(|reads| reads.cursors_after(advance_to)).unwrap_or_default();
				self.dispatch_commit(state, ctx, slice, advance_to, lsn, more, holds);
			}
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow step failed: {e}"));
			}
		}
	}

	pub(crate) fn request_load(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		from: CommitVersion,
		up_to: CommitVersion,
	) {
		let lsn = state.read_lsn(from);
		state.awaiting_load = true;
		state.waits.begin_load();
		state.loading_from = from;
		let self_ref = ctx.self_ref().clone();
		let reply: CommitLoaderReply = Box::new(move |outcome| {
			let _ = self_ref.send(FlowActorMessage::Loaded {
				outcome,
			});
		});
		if self.loader
			.send(CommitLoaderMessage::Fetch {
				after: (from, lsn),
				up_to,
				budget: self.load_batch_bytes,
				reply,
			})
			.is_err()
		{
			state.awaiting_load = false;
			state.waits.end_load();
			if !ctx.is_cancelled() {
				panic!("flow {} loader stopped outside shutdown", self.flow_id.0);
			}
		}
	}

	pub(crate) fn on_loaded(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		outcome: Result<Loaded, ValueError>,
	) {
		state.awaiting_load = false;
		state.waits.end_load();
		if state.poisoned {
			return;
		}
		match outcome {
			Ok(loaded) => {
				state.mark_read(state.loading_from, &loaded.entries, loaded.advance_to);
				state.read_cache.insert(state.loading_from, loaded.entries, loaded.advance_to);
				if state.committing {
					state.drain_after_commit = true;
					return;
				}
				let _ = ctx.self_ref().send(FlowActorMessage::Drain);
			}
			Err(_) if state.committing => {
				state.drain_after_commit = true;
			}
			Err(e) => {
				self.retry_or_poison(
					state,
					ctx,
					Strike::Step,
					format!("flow catch-up load failed: {e}"),
				);
			}
		}
	}

	pub(crate) fn dispatch_commit(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		mut slice: FlowSlice,
		advance_to: CommitVersion,
		lsn: Lsn,
		more: bool,
		holds: OutputWatermarkHolds,
	) {
		reifydb_assertions! {
			assert!(
				!slice.checkpoints.is_empty()
					|| state.backfill_progress.as_ref().is_some_and(BackfillProgress::non_final_in_flight),
				"a slice commit must carry a checkpoint for {advance_to:?}; committing one without \
				 would record a durability this commit never wrote, and the flow would stop \
				 checkpointing because it believes it has nothing left to record"
			);
			for (key, _) in slice.combined.iter_sorted() {
				assert!(
					reifydb_flow_async::transaction::read::read_from(key)
						!= reifydb_flow_async::transaction::read::ReadFrom::Query,
					"flow {:?} committed {:?}, a key it reads back through the query pinned at its cursor, which never sees this commit",
					self.flow_id,
					reifydb_model::key::tag::KeyTag::of(key)
				);
			}
		}
		state.hold_cache = None;
		state.committing = true;
		state.waits.begin_commit(CommitWait::Slice);
		state.flow_engine.drop_written_rows(&slice.combined);
		state.pending_lsn = lsn;
		state.pending_holds = holds;
		let self_ref = ctx.self_ref().clone();
		let reply: SliceCommitReply = Box::new(move |result| {
			let (result, committed) = match result {
				Ok(committed) => (Ok(()), Some(committed)),
				Err(e) => (Err(e), None),
			};
			let _ = self_ref.send(FlowActorMessage::SliceCommitted {
				advance_to,
				more,
				result,
				committed,
			});
		});
		slice.owned_queues = Arc::clone(&self.owned_queues);
		if self.commit_target()
			.send(CommitterMessage::Slice {
				slice,
				reply,
			})
			.is_err()
		{
			state.committing = false;
			state.waits.end_commit();
			if !ctx.is_cancelled() {
				panic!("flow {} committer stopped outside shutdown", self.flow_id.0);
			}
		}
	}

	#[instrument(name = "flow::actor::on_slice_committed", level = "trace", skip_all)]
	pub(crate) fn on_slice_committed(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		advance_to: CommitVersion,
		more: bool,
		result: Result<(), ValueError>,
		committed: Option<CommitVersion>,
	) {
		state.committing = false;
		state.waits.end_commit();
		let holds = take(&mut state.pending_holds);
		if result.is_ok()
			&& let Some(version) = committed
		{
			let at = if version > CommitVersion(0) {
				version
			} else {
				advance_to
			};
			for hold in holds {
				self.substrate.output_watermarks.publish(hold.object, hold.output_watermark, at);
			}
		}
		match result {
			Ok(()) => {
				state.step_retry_count = 0;
				state.flow_engine.accept_source_watermarks(true);
				if state.backfilling && !self.backfill_piece_landed(state) {
					self.resume_after_commit(state, ctx, true);
					return;
				}
				state.backfilling = false;
				state.backfill_progress = None;
				state.snapshot = None;
				*self.create_snapshot.lock() = None;
				for (producer, cursor) in take(&mut state.pending_view_cursors) {
					let current = state.view_cursors.entry(producer).or_insert(cursor);
					if cursor > *current {
						*current = cursor;
					}
				}
				state.cursor = advance_to;
				state.cursor_lsn = state.pending_lsn;
				state.durable_cursor = advance_to;
				state.last_checkpoint_at = self.clock.now();
				for reply in take(&mut state.checkpoint_replies) {
					reply();
				}
				self.move_lookup_lease(state);
				self.publish_position(advance_to);
				self.resume_after_commit(state, ctx, more);
				self.request_forget_scan(state, ctx);
				self.request_row_scan(state, ctx);
				self.request_cell_scan(state, ctx);
				let held = state.flow_engine.take_forget_pass_held();
				if !more && (state.flow_engine.take_timers_held()
					|| held || state.flow_engine.scan_answered())
				{
					let _ = ctx.self_ref().send(FlowActorMessage::TickNow);
				}
			}
			Err(e) => {
				state.pending_view_cursors.clear();
				state.checkpoint_replies.clear();
				if state.backfilling && TransactionError::is_commit_too_large(&e) {
					self.split_backfill_piece(state, ctx, e);
					return;
				}
				if state.backfilling {
					state.backfill_progress = None;
					state.snapshot = None;
				}
				if !state.backfilling && TransactionError::is_commit_too_large(&e) {
					let span = (advance_to.0 - state.cursor.0) / 2;
					if span == 0 {
						if self.flow_dropped() {
							debug!(
								flow_id = self.flow_id.0,
								reason = %e,
								"version over the commit record limit after a flow was dropped, waiting for the supervisor's stop"
							);
							return;
						}
						self.poison(
							state,
							ctx,
							format!(
								"version {} alone is over the commit record limit: {e}",
								advance_to.0
							),
						);
						return;
					}
					let end = state.split.map_or(advance_to, |split| split.end);
					state.split = Some(Split {
						end,
						span,
					});
					match self.rebuild_flow_engine(state, &e.to_string()) {
						Ok(true) => {}
						Ok(false) => return,
						Err(rebuild) => {
							self.poison(
								state,
								ctx,
								format!(
									"flow engine rebuild failed after error: {rebuild} (original: slice commit failed: {e})"
								),
							);
							return;
						}
					}
					warn!(
						flow_id = self.flow_id.0,
						end = end.0,
						span,
						reason = %e,
						"commit over the record limit, rebuilt operators and halving the slice"
					);
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
					return;
				}
				self.retry_or_poison(state, ctx, Strike::Step, format!("slice commit failed: {e}"));
			}
		}
	}

	pub(crate) fn on_tick_committed(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		result: Result<(), ValueError>,
	) {
		state.committing = false;
		state.waits.end_commit();
		match result {
			Ok(()) => {
				state.retry_count = 0;
				state.flow_engine.accept_source_watermarks(true);
				self.move_lookup_lease(state);
				self.flow_tracker.record_tick(self.flow_id);
				self.resume_after_commit(state, ctx, false);
				self.request_forget_scan(state, ctx);
				self.request_row_scan(state, ctx);
				self.request_cell_scan(state, ctx);
				if state.flow_engine.take_timers_held() || state.flow_engine.scan_answered() {
					let _ = ctx.self_ref().send(FlowActorMessage::TickNow);
				}
			}
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Tick, format!("tick commit failed: {e}"));
			}
		}
	}

	pub(crate) fn on_publish_restored_output_watermarks(&self, state: &mut FlowActorState) {
		if state.poisoned {
			return;
		}
		let resolved = self.computer.resolved_holds(&mut state.flow_engine, self.flow_id, self.initial_cursor);
		state.flow_engine.discard_staged_source_watermarks();
		match resolved {
			Ok((holds, _)) => {
				for hold in holds {
					self.substrate.output_watermarks.publish(
						hold.object,
						hold.output_watermark,
						self.initial_cursor,
					);
				}
			}
			Err(e) => warn!(
				flow_id = self.flow_id.0,
				error = %e,
				"failed to republish restored output watermarks; consumers stay at the epoch until this flow commits a slice"
			),
		}
	}

	fn backfill_piece_landed(&self, state: &mut FlowActorState) -> bool {
		match state.backfill_progress.as_mut().and_then(BackfillProgress::landed) {
			Some(last) => last,
			None => panic!("flow {} committed a backfill piece it never recorded", self.flow_id.0),
		}
	}

	fn split_backfill_piece(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, e: ValueError) {
		let Some(splittable) = state.backfill_progress.as_mut().and_then(BackfillProgress::split) else {
			panic!("flow {} hit the record limit on a backfill piece it never recorded", self.flow_id.0);
		};
		if !splittable {
			self.poison(
				state,
				ctx,
				format!(
					"a backfill piece that cannot be split further is over the commit record limit: {e}"
				),
			);
			return;
		}
		match self.rebuild_flow_engine(state, &e.to_string()) {
			Ok(true) => {}
			Ok(false) => return,
			Err(rebuild) => {
				self.poison(
					state,
					ctx,
					format!(
						"flow engine rebuild failed after error: {rebuild} (original: backfill piece commit failed: {e})"
					),
				);
				return;
			}
		}
		warn!(
			flow_id = self.flow_id.0,
			budget = state.backfill_progress.as_ref().map(BackfillProgress::budget),
			reason = %e,
			"backfill piece over the record limit, rebuilt operators and halving the piece budget"
		);
		let _ = ctx.self_ref().send(FlowActorMessage::Drain);
	}

	fn resume_after_commit(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, more: bool) {
		state.backlog = more;
		let missed = self
			.flow_tracker
			.last_commit(self.flow_id)
			.is_some_and(|commit| commit > state.cursor && commit <= self.control.get());
		if more || take(&mut state.drain_after_commit) || missed {
			let _ = ctx.self_ref().send(FlowActorMessage::Drain);
		}
	}
}
