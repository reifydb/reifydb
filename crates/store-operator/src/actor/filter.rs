// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_filter::adaptive::RebuildHandle;
use reifydb_model::interface::catalog::flow::OperatorId;
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		system::{ActorConfig, ActorSpawner},
		traits::{Actor, Directive},
	},
	context::clock::Instant,
};
use reifydb_store_api::operator::error::StoreOperatorError;
use reifydb_value::value::duration::Duration;
use tracing::debug;

use crate::{
	filter::{FILTER_HEADROOM, FILTER_KEYS_MIN, FILTER_SCAN_SLICE, OperatorFilter, key_hash},
	persistent::Enumerate,
	store::buffered_disk::BufferedDiskOperatorStore,
};

const SLICE_DELAY: Duration = Duration::from_milliseconds_const(5);

pub enum KeyFilterMessage {
	Due(OperatorId),
	Slice,
}

pub struct KeyFilterActor {
	store: BufferedDiskOperatorStore,
}

struct Build {
	operator: OperatorId,
	filter: Arc<OperatorFilter>,
	handle: RebuildHandle,
	size: u64,
	cursor: Option<EncodedKey>,
	scanned: u64,
	started: Instant,
	not_ready_since: Option<Instant>,
}

pub struct KeyFilterState {
	queue: BTreeSet<OperatorId>,
	due_since: BTreeMap<OperatorId, Instant>,
	scanned: BTreeMap<OperatorId, (Arc<OperatorFilter>, u64)>,
	build: Option<Build>,
}

impl KeyFilterActor {
	pub fn spawn(spawner: &ActorSpawner, store: BufferedDiskOperatorStore) -> ActorRef<KeyFilterMessage> {
		spawner.spawn_maintenance(
			"operator-key-filter",
			Self {
				store,
			},
		)
		.actor_ref()
		.clone()
	}

	fn start_next(&self, state: &mut KeyFilterState, ctx: &Context<KeyFilterMessage>) {
		if state.build.is_some() {
			return;
		}
		while let Some(operator) = state.queue.pop_first() {
			let due_since = state.due_since.remove(&operator);
			let Some(filter) = self.store.flush.filters().get(operator) else {
				continue;
			};
			filter.take_queued();
			if !filter.is_stale() {
				continue;
			}
			let size = match state.scanned.get(&operator) {
				Some((tracked, scanned)) if Arc::ptr_eq(tracked, &filter) => {
					(scanned * FILTER_HEADROOM).max(FILTER_KEYS_MIN)
				}
				_ => match self.store.persistent.state_key_count(operator) {
					Ok(count) => (count * FILTER_HEADROOM).max(FILTER_KEYS_MIN),
					Err(StoreOperatorError::Closed) => return,
					Err(err) => {
						panic!("operator {} key count for its filter failed: {err}", operator.0)
					}
				},
			};
			let not_ready_since = match filter.keys.is_enabled() {
				true => None,
				false => Some(due_since.unwrap_or_else(|| ctx.system().clock().instant())),
			};
			let handle = filter.keys.begin_rebuild(size);
			state.build = Some(Build {
				operator,
				filter,
				handle,
				size,
				cursor: None,
				scanned: 0,
				started: ctx.system().clock().instant(),
				not_ready_since,
			});
			ctx.schedule_once(SLICE_DELAY, || KeyFilterMessage::Slice);
			return;
		}
	}

	fn slice(&self, state: &mut KeyFilterState, ctx: &Context<KeyFilterMessage>) -> Result<(), StoreOperatorError> {
		let Some(build) = state.build.as_mut() else {
			return Ok(());
		};
		let keys =
			self.store.persistent.state_keys(build.operator, build.cursor.as_ref(), FILTER_SCAN_SLICE)?;
		let hashes: Vec<u64> = keys.iter().map(key_hash).collect();
		build.handle.feed(&hashes);
		build.scanned += keys.len() as u64;
		if keys.len() == FILTER_SCAN_SLICE {
			build.cursor = keys.into_iter().last();
			ctx.schedule_once(SLICE_DELAY, || KeyFilterMessage::Slice);
			return Ok(());
		}
		let Some(build) = state.build.take() else {
			return Ok(());
		};
		build.filter.keys.commit_rebuild(build.handle);
		self.store.flush.filters().built(
			build.scanned,
			Duration::from_std(build.started.elapsed()),
			build.not_ready_since.map(|since| Duration::from_std(since.elapsed())),
		);
		debug!(
			operator = build.operator.0,
			keys = build.scanned,
			size = build.size,
			"operator key filter built"
		);
		let filters = self.store.flush.filters();
		state.scanned.retain(|operator, (tracked, _)| {
			filters.get(*operator).is_some_and(|current| Arc::ptr_eq(&current, tracked))
		});
		if filters.get(build.operator).is_some_and(|current| Arc::ptr_eq(&current, &build.filter)) {
			state.scanned.insert(build.operator, (Arc::clone(&build.filter), build.scanned));
			if build.filter.is_stale() {
				state.queue.insert(build.operator);
			}
		}
		self.start_next(state, ctx);
		Ok(())
	}
}

impl Actor for KeyFilterActor {
	type State = KeyFilterState;
	type Message = KeyFilterMessage;

	fn init(&self, _ctx: &Context<KeyFilterMessage>) -> KeyFilterState {
		KeyFilterState {
			queue: BTreeSet::new(),
			due_since: BTreeMap::new(),
			scanned: BTreeMap::new(),
			build: None,
		}
	}

	fn handle(
		&self,
		state: &mut KeyFilterState,
		msg: KeyFilterMessage,
		ctx: &Context<KeyFilterMessage>,
	) -> Directive {
		if ctx.is_cancelled() {
			return Directive::Stop;
		}
		match msg {
			KeyFilterMessage::Due(operator) => {
				state.queue.insert(operator);
				state.due_since.entry(operator).or_insert_with(|| ctx.system().clock().instant());
				self.start_next(state, ctx);
			}
			KeyFilterMessage::Slice => {
				let operator = state.build.as_ref().map(|build| build.operator);
				match self.slice(state, ctx) {
					Ok(()) => {}
					Err(StoreOperatorError::Closed) => return Directive::Stop,
					Err(err) => panic!(
						"operator {} key filter scan failed: {err}",
						operator.expect("a key scan error comes from a build in progress").0
					),
				}
			}
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(4096)
	}
}
