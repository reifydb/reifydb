// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::collections::BTreeSet;
use std::{mem::take, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::actors::flow::FlowActorMessage;
use reifydb_flow_async::engine::output_watermark_hold::OutputWatermarkHolds;
use reifydb_model::{
	actors::pending::Pending,
	common::{CommitVersion, SourceVersion},
	delta::RemoveVisibility,
};
#[cfg(reifydb_assertions)]
use reifydb_model::{
	interface::catalog::{id::object::ViewId, storage::StorageId},
	key::any::TaggedKey,
};
use reifydb_runtime::actor::{context::Context, traits::Directive};
use reifydb_value::{error::ValueError, reifydb_assertions};
use tracing::{instrument, warn};

use crate::{
	commit::committer::{CommitterMessage, FlowSlice, SliceCommitReply, TickCommitReply, produced_output},
	control::actor::{CommitWait, FlowActor, FlowActorState, Strike},
};

impl FlowActor {
	#[instrument(name = "flow::actor::on_tick", level = "trace", skip_all)]
	pub(crate) fn on_tick(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, rearm: bool) {
		let mut retrying = false;
		if self.ticks_enabled && !state.poisoned && !state.committing && !state.backfilling {
			state.flow_engine.scan_expired_rows(true);
			let ticked =
				self.lookup_computer(state).tick(&mut state.flow_engine, self.flow_id, state.cursor);
			match ticked {
				Ok((pending, emitted, holds)) => {
					state.retry_count = 0;
					if produced_output(&pending, emitted) {
						self.dispatch_tick_commit(state, ctx, pending, holds);
					} else {
						state.flow_engine.accept_source_watermarks(false);
						self.publish_tick_holds(state.cursor, holds);
						self.flow_tracker.record_tick(self.flow_id);
						self.request_row_scan(state, ctx);
						self.request_cell_scan(state, ctx);
					}
				}
				Err(e) => {
					self.retry_or_poison(
						state,
						ctx,
						Strike::Tick,
						format!("flow tick failed: {e}"),
					);
					retrying = true;
				}
			}
		}

		if rearm {
			ctx.schedule_once(self.tick_interval(), || FlowActorMessage::Tick);
		}

		if !retrying && !state.poisoned && !state.committing {
			let _ = ctx.self_ref().send(FlowActorMessage::Drain);
		}
	}

	pub(crate) fn on_sample(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let Some(interval) = self.sample_interval() else {
			return;
		};
		if !state.poisoned {
			state.flow_engine.sample_operators();
		}
		ctx.schedule_once(interval, || FlowActorMessage::Sample);
	}

	fn publish_tick_holds(&self, cursor: CommitVersion, holds: OutputWatermarkHolds) {
		if holds.is_empty() {
			return;
		}
		assert!(
			cursor > CommitVersion(0),
			"flow {} ticked with an output watermark to publish before its first step moved the cursor off zero",
			self.flow_id.0
		);
		for hold in holds {
			self.substrate.output_watermarks.publish(hold.object, hold.output_watermark, cursor);
		}
	}

	fn dispatch_tick_commit(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		pending: Pending,
		holds: OutputWatermarkHolds,
	) {
		reifydb_assertions! {
			for (key, _) in pending.iter_sorted() {
				assert!(
					reifydb_flow_async::transaction::read::read_from(key)
						!= reifydb_flow_async::transaction::read::ReadFrom::Query,
					"flow {:?} committed {:?} on a tick, a key it reads back through the query pinned at its cursor, which never sees this commit",
					self.flow_id,
					reifydb_model::key::tag::KeyTag::of(key)
				);
			}
		}
		state.hold_cache = None;
		state.committing = true;
		state.waits.begin_commit(CommitWait::Tick);
		state.flow_engine.drop_written_rows(&pending);
		state.drain_after_commit = true;
		let self_ref = ctx.self_ref().clone();
		let output_watermarks = self.substrate.output_watermarks.clone();
		let reply: TickCommitReply = Box::new(move |result| {
			if let Ok(version) = result {
				for hold in holds {
					output_watermarks.publish(hold.object, hold.output_watermark, version);
				}
			}
			let _ = self_ref.send(FlowActorMessage::TickCommitted {
				result: result.map(|_| ()),
			});
		});
		if self.commit_target()
			.send(CommitterMessage::Tick {
				flow_id: self.flow_id,
				members: self.members.iter().map(|(member, _)| member.id).collect(),
				source: SourceVersion(state.cursor.0 + 1),
				pending,
				owned_queues: Arc::clone(&self.owned_queues),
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

	#[instrument(name = "flow::actor::on_remove_expired", level = "trace", skip_all)]
	pub(crate) fn on_remove_expired(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		keys: Vec<EncodedKey>,
		visibility: RemoveVisibility,
	) {
		if keys.is_empty() {
			return;
		}
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let parked = state.expired.get_or_insert_with(Pending::new);
		match visibility {
			RemoveVisibility::Announced => parked.remove(keys),
			RemoveVisibility::Silent => {
				for key in keys {
					parked.remove_silent(key);
				}
			}
			RemoveVisibility::Unobserved => {
				for key in keys {
					parked.remove_unobserved(key);
				}
			}
		}
		self.start_expire(state, ctx);
	}

	#[instrument(name = "flow::actor::start_expire", level = "trace", skip_all)]
	pub(crate) fn start_expire(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.expired.is_none() {
			return;
		}
		if state.poisoned || state.pending_stop.is_some() {
			state.expired = None;
			return;
		}
		if state.committing || state.backfilling {
			return;
		}
		let Some(pending) = state.expired.take() else {
			return;
		};
		reifydb_assertions! {
			for (key, _) in pending.iter_sorted() {
				assert!(
					reifydb_flow_async::transaction::read::read_from(key)
						!= reifydb_flow_async::transaction::read::ReadFrom::Query,
					"flow {:?} committed {:?} on an expire hand-off, a key it reads back through the query pinned at its cursor, which never sees this commit",
					self.flow_id,
					reifydb_model::key::tag::KeyTag::of(key)
				);
			}
			self.assert_owns_handed_keys(&pending);
		}
		state.hold_cache = None;
		state.committing = true;
		state.waits.begin_commit(CommitWait::Expire);
		state.flow_engine.drop_written_rows(&pending);
		state.drain_after_commit = true;
		let self_ref = ctx.self_ref().clone();
		let reply: TickCommitReply = Box::new(move |result| {
			let _ = self_ref.send(FlowActorMessage::ExpireCommitted {
				result: result.map(|_| ()),
			});
		});
		if self.commit_target()
			.send(CommitterMessage::Tick {
				flow_id: self.flow_id,
				members: self.members.iter().map(|(member, _)| member.id).collect(),
				source: SourceVersion(state.cursor.0 + 1),
				pending,
				owned_queues: Arc::clone(&self.owned_queues),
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

	pub(crate) fn on_expire_committed(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		result: Result<(), ValueError>,
	) {
		state.committing = false;
		state.waits.end_commit();
		match result {
			Ok(()) => {
				if take(&mut state.drain_after_commit) {
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
				}
			}
			Err(e) => self.retry_or_poison(state, ctx, Strike::Step, format!("expire commit failed: {e}")),
		}
	}

	#[cfg(reifydb_assertions)]
	fn assert_owns_handed_keys(&self, pending: &Pending) {
		let sinks: BTreeSet<ViewId> = self
			.flow
			.sink_views()
			.chain(self.members.iter().flat_map(|(member, _)| member.sink_views()))
			.collect();
		for (key, _) in pending.iter_sorted() {
			let tagged = TaggedKey::decode(key);
			let storage = match &tagged {
				Some(TaggedKey::Row(row)) => Some(row.storage),
				Some(TaggedKey::PartitionedRow(row)) => Some(row.storage),
				Some(TaggedKey::SeriesRow(row)) => Some(row.storage),
				Some(TaggedKey::PartitionedSeriesRow(row)) => Some(row.storage),
				_ => None,
			};
			let owned = match storage {
				Some(StorageId::View(id)) => sinks.contains(&id),
				Some(StorageId::Queue(id)) => self.owned_queues.contains(&id),
				_ => false,
			};
			assert!(
				owned,
				"flow {:?}: an expire hand-off carried a key this flow does not own: {:?} on {:?}",
				self.flow_id,
				tagged.as_ref().map(TaggedKey::kind),
				storage
			);
		}
	}

	pub(crate) fn stop_if_pending(&self, state: &mut FlowActorState) -> Directive {
		if state.committing {
			return Directive::Continue;
		}
		let Some((delete_checkpoint, reply)) = state.pending_stop.take() else {
			return Directive::Continue;
		};
		state.flow_engine.unregister_operator_metrics();
		state.waits.clear();
		self.on_stop(delete_checkpoint);
		self.health.clear(self.flow_id);
		(reply)();
		Directive::Stop
	}

	fn on_stop(&self, delete_checkpoint: bool) {
		if delete_checkpoint {
			let mut slice = FlowSlice::empty();
			slice.checkpoint_deletes.extend(self.unit_ids());
			let reply: SliceCommitReply = Box::new(|_| {});
			let _ = self.committer.send(CommitterMessage::Slice {
				slice,
				reply,
			});
		}
	}
}
