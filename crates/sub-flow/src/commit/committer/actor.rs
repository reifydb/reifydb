// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::take,
	sync::Arc,
};

use reifydb_flow_async::transaction::substrate::operator_section;
use reifydb_model::{
	actors::pending::Pending,
	common::SourceVersion,
	interface::catalog::{flow::FlowId, id::buffer::QueueId},
};
use reifydb_runtime::actor::{
	context::Context,
	system::ActorConfig,
	traits::{Actor, Directive},
};
use reifydb_store_operator::api::StateWrite;
use tracing::instrument;

use crate::commit::committer::{
	COMMITTER_BATCH_SIZE, Committer, CommitterActor, CommitterMessage, CommitterState, FlowSlice, SliceCommitReply,
	TickCommitReply,
};

impl CommitterActor {
	pub fn new(committer: Committer) -> Self {
		Self {
			committer,
			name: "flow-committer",
		}
	}

	pub fn named(mut self, name: &'static str) -> Self {
		self.name = name;
		self
	}

	fn enqueue(
		&self,
		state: &mut CommitterState,
		ctx: &Context<CommitterMessage>,
		source: SourceVersion,
		slice: FlowSlice,
		reply: SliceCommitReply,
	) {
		state.groups.entry(source).or_default().push((slice, reply));
		if state.flush_queued {
			return;
		}
		if ctx.self_ref().send(CommitterMessage::Flush).is_ok() {
			state.flush_queued = true;
		} else {
			self.flush(state);
		}
	}

	fn flush(&self, state: &mut CommitterState) {
		if state.groups.is_empty() {
			return;
		}
		self.flush_groups(take(&mut state.groups));
	}

	#[instrument(name = "flow::committer::flush", level = "debug", skip_all, fields(
		committer = self.name,
		groups = groups.len(),
		slices = groups.values().map(Vec::len).sum::<usize>()
	))]
	fn flush_groups(&self, groups: BTreeMap<SourceVersion, Vec<(FlowSlice, SliceCommitReply)>>) {
		for (_, group) in groups {
			let (slices, replies): (Vec<FlowSlice>, Vec<SliceCommitReply>) = group.into_iter().unzip();
			self.committer.commit_slices(
				self.name,
				Arc::new(slices),
				replies.into_iter().enumerate().collect(),
			);
		}
	}

	#[instrument(name = "flow::committer::submit_tick", level = "debug", skip_all, fields(committer = self.name))]
	fn submit_tick(
		&self,
		flow_id: FlowId,
		members: Vec<FlowId>,
		source: SourceVersion,
		pending: Pending,
		owned_queues: Arc<BTreeSet<QueueId>>,
		reply: TickCommitReply,
	) {
		let (operator, existed) = match operator_section(&self.committer.operators, &pending, &[], &[]) {
			Ok(section) => section,
			Err(e) => return (reply)(Err(e)),
		};

		let guard = self.committer.operators.begin_commit();
		let result = self.committer.commit_tick(&pending, source, operator.clone(), &owned_queues);
		match result {
			Ok(committed) => {
				self.committer.apply_operator_slice(&operator, &existed, committed);
				let version = committed.version;
				self.committer.materialization.record_output(version);
				self.committer.flow_tracker.record_commit(flow_id, version);
				self.committer.flow_tracker.record_tick_output(flow_id, source);
				for member in &members {
					self.committer.flow_tracker.record_commit(*member, version);
					self.committer.flow_tracker.record_tick_output(*member, source);
				}
				(reply)(Ok(version));
			}
			Err(e) => (reply)(Err(e)),
		}
		drop(guard);
	}
}

impl Actor for CommitterActor {
	type State = CommitterState;
	type Message = CommitterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		CommitterState {
			groups: BTreeMap::new(),
			flush_queued: false,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			CommitterMessage::Slice {
				slice,
				reply,
			} => match slice.source {
				Some(source) => self.enqueue(state, ctx, source, slice, reply),
				None => {
					self.flush(state);
					self.committer.commit_slices(
						self.name,
						Arc::new(vec![slice]),
						vec![(0, reply)],
					);
				}
			},
			CommitterMessage::Tick {
				flow_id,
				members,
				source,
				pending,
				owned_queues,
				reply,
			} => {
				self.flush(state);
				self.submit_tick(flow_id, members, source, pending, owned_queues, reply)
			}
			CommitterMessage::Flush => {
				state.flush_queued = false;
				self.flush(state);
			}
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().batch_size(COMMITTER_BATCH_SIZE)
	}
}
