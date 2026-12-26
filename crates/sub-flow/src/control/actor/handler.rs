// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	sync::atomic::Ordering,
};

use reifydb_core::actors::flow::FlowActorMessage;
use reifydb_flow_async::engine::output_watermark_hold::OutputWatermarkHolds;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::actor::{
	context::Context,
	system::ActorConfig,
	traits::{Actor, Directive},
};
use reifydb_wal::lsn::Lsn;
use tracing::{debug, error, trace_span};

use crate::{
	commit::merge::{HeldReads, ReadCache},
	control::actor::{
		FlowActor, FlowActorState,
		spans::{WaitSpans, message_kind},
	},
};

impl Actor for FlowActor {
	type State = FlowActorState;
	type Message = FlowActorMessage;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		let mut flow_engine = self.build_flow_engine();
		let mut poisoned = match self.register_flow(&mut flow_engine) {
			Ok(()) => false,
			Err(e) if self.flow_dropped() => {
				debug!(
					flow_id = self.flow_id.0,
					error = %e,
					"failed to register after a flow was dropped, waiting for the supervisor's stop"
				);
				true
			}
			Err(e) => {
				error!(flow_id = self.flow_id.0, error = %e, "failed to register flow, poisoning");
				self.report_poisoned(ctx, format!("registration failed: {}: {}", e.code, e.message));
				true
			}
		};
		let lookup_lease = match self.restore_lookup_lease() {
			Ok(lease) => lease,
			Err(e) => {
				error!(flow_id = self.flow_id.0, error = %e, "failed to take the lookup lease, poisoning");
				self.report_poisoned(ctx, format!("lookup lease failed: {e}"));
				poisoned = true;
				None
			}
		};

		if self.ticks_enabled && !poisoned {
			self.flow_tracker.track_ticks(self.flow_id);
		}
		self.publish_position(self.initial_cursor);

		ctx.schedule_once(self.tick_interval(), || FlowActorMessage::Tick);
		if let Some(interval) = self.sample_interval() {
			ctx.schedule_once(interval, || FlowActorMessage::Sample);
		}
		if self.initial_cursor > CommitVersion::BEFORE_FIRST {
			let _ = ctx.self_ref().send(FlowActorMessage::PublishRestoredOutputWatermarks);
		}

		let state = FlowActorState {
			flow_engine,
			pending_stop: None,
			source_objects: self.initial_source_objects.clone(),
			completeness_objects: self.initial_completeness_objects.clone(),
			cursor: self.initial_cursor,
			cursor_lsn: self.initial_cursor_lsn,
			pending_lsn: self.initial_cursor_lsn,
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: self.initial_cursor,
			committing: false,
			awaiting_load: false,
			poisoned,
			retry_count: 0,
			step_retry_count: 0,
			pending_holds: OutputWatermarkHolds::new(),
			drain_after_commit: false,
			last_checkpoint_at: self.clock.now(),
			checkpoint_replies: Vec::new(),
			view_cursors: HashMap::new(),
			pending_view_cursors: HashMap::new(),
			asked: HashMap::new(),
			read_cache: ReadCache::default(),
			read_marks: BTreeMap::new(),
			held_reads: HeldReads::default(),
			loading_from: self.initial_cursor,
			backfilling: self.backfill,
			snapshot: None,
			backfill_progress: None,
			lookup_lease,
			hold_cache: None,
			backlog: false,
			split: None,
			expired: None,
			forget_scan: 0,
			row_scan: 0,
			cell_scan: 0,
			waits: WaitSpans::default(),
		};

		if !state.poisoned {
			let _ = ctx.self_ref().send(FlowActorMessage::Drain);
			if state.cursor > CommitVersion(0) {
				let _ = ctx.self_ref().send(FlowActorMessage::TickNow);
			}
		}

		state
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		let _handling = trace_span!("flow::actor::handle", kind = message_kind(&msg)).entered();
		match msg {
			FlowActorMessage::Drain => {
				self.on_drain(state, ctx);
				Directive::Continue
			}
			FlowActorMessage::Wake => {
				if !state.poisoned {
					ctx.schedule_once(self.wake_coalesce, || FlowActorMessage::TrailingWake);
					if state.committing || state.awaiting_load {
						state.drain_after_commit = true;
					} else {
						let _ = ctx.self_ref().send(FlowActorMessage::Drain);
					}
				}
				Directive::Continue
			}
			FlowActorMessage::TrailingWake => {
				if !state.poisoned && self.wake_pending.load(Ordering::SeqCst) {
					ctx.schedule_once(self.wake_coalesce, || FlowActorMessage::TrailingWake);
					if state.committing || state.awaiting_load {
						state.drain_after_commit = true;
					} else {
						let _ = ctx.self_ref().send(FlowActorMessage::Drain);
					}
				}
				Directive::Continue
			}
			FlowActorMessage::Loaded {
				outcome,
			} => {
				self.on_loaded(state, ctx, outcome);
				Directive::Continue
			}
			FlowActorMessage::Tick => {
				self.on_tick(state, ctx, true);
				Directive::Continue
			}
			FlowActorMessage::TickNow => {
				self.on_tick(state, ctx, false);
				Directive::Continue
			}
			FlowActorMessage::Sample => {
				self.on_sample(state, ctx);
				Directive::Continue
			}
			FlowActorMessage::PublishRestoredOutputWatermarks => {
				self.on_publish_restored_output_watermarks(state);
				Directive::Continue
			}
			FlowActorMessage::UpdateSources {
				source_objects,
				completeness_objects,
			} => {
				state.source_objects = source_objects;
				state.completeness_objects = completeness_objects;
				if !state.poisoned && !state.committing {
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
				}
				Directive::Continue
			}
			FlowActorMessage::SliceCommitted {
				advance_to,
				more,
				result,
				committed,
			} => {
				self.on_slice_committed(state, ctx, advance_to, more, result, committed);
				self.start_expire(state, ctx);
				self.stop_if_pending(state)
			}
			FlowActorMessage::TickCommitted {
				result,
			} => {
				self.on_tick_committed(state, ctx, result);
				self.start_expire(state, ctx);
				self.stop_if_pending(state)
			}
			FlowActorMessage::RemoveExpired {
				keys,
				visibility,
			} => {
				self.on_remove_expired(state, ctx, keys, visibility);
				Directive::Continue
			}
			FlowActorMessage::ForgetScanned {
				scan,
				outcome,
			} => {
				self.on_forget_scanned(state, ctx, scan, outcome);
				Directive::Continue
			}
			FlowActorMessage::RowsScanned {
				scan,
				outcome,
			} => {
				self.on_rows_scanned(state, ctx, scan, outcome);
				Directive::Continue
			}
			FlowActorMessage::CellsScanned {
				scan,
				outcome,
			} => {
				self.on_cells_scanned(state, ctx, scan, outcome);
				Directive::Continue
			}
			FlowActorMessage::ExpireCommitted {
				result,
			} => {
				self.on_expire_committed(state, ctx, result);
				self.start_expire(state, ctx);
				self.stop_if_pending(state)
			}
			FlowActorMessage::CheckpointNow {
				reply,
			} => {
				if state.poisoned || state.backfilling || state.awaiting_load {
					return Directive::Continue;
				}
				if state.committing {
					state.checkpoint_replies.push(reply);
				} else if state.cursor > state.durable_cursor {
					state.checkpoint_replies.push(reply);
					state.last_checkpoint_at = self.clock.now();
					self.checkpoint_cursor(state, ctx);
				}
				Directive::Continue
			}
			FlowActorMessage::Stop {
				delete_checkpoint,
				reply,
			} => {
				state.expired = None;
				state.pending_stop = Some((delete_checkpoint, reply));
				self.stop_if_pending(state)
			}
		}
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().batch_size(self.batch_size)
	}
}
