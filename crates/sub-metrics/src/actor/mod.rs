// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, sync::Arc};

use reifydb_catalog::metrics::storage::{metrics::MetricsReader, multi::StorageMetricsWriter};
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	actors::metrics::MetricsMessage,
	common::CommitVersion,
	event::{
		EventBus,
		metric::{
			MultiCommittedEvent, MultiDelete, MultiEviction, MultiPersist, MultiSweptEvent, MultiWrite,
			PriorSize, RequestExecutedEvent,
		},
		store::MetricsProcessedEvent,
	},
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		store::Tier,
	},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		traits::{Actor, Directive},
	},
	context::{clock::Clock, transaction::TransactionContext},
};
use reifydb_store_commit::VersionedGetResult;
use reifydb_store_multi::MultiStore;
use reifydb_store_single::SingleStore;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};
use tracing::trace;

use crate::{
	accumulator::StatementMetricsAccumulator,
	actor::rows::{flow_state_rows, storage_rows},
	domains::epoch::EpochGauge,
	framework::spec::{MetricsDomain, Surface},
	sampler::SamplerMessage,
};

mod history;
mod rows;

fn flush_interval_default() -> Duration {
	Duration::from_seconds(10).unwrap()
}

pub struct MetricsFlushActor {
	ctx: Arc<TransactionContext>,
	accumulator: Arc<StatementMetricsAccumulator>,
	event_bus: EventBus,
	single_store: SingleStore,
	resolver: MultiStore,
	drain: Option<(StandardEngine, Clock)>,
	config: Option<Arc<dyn GetConfig>>,
	flush_interval_override: Option<Duration>,
	epoch_gauge: Option<Arc<EpochGauge>>,
	sampler: Option<ActorRef<SamplerMessage>>,
}

impl MetricsFlushActor {
	pub fn new(
		ctx: Arc<TransactionContext>,
		accumulator: Arc<StatementMetricsAccumulator>,
		event_bus: EventBus,
		single_store: SingleStore,
		resolver: MultiStore,
	) -> Self {
		Self {
			ctx,
			accumulator,
			event_bus,
			single_store,
			resolver,
			drain: None,
			config: None,
			flush_interval_override: None,
			epoch_gauge: None,
			sampler: None,
		}
	}

	pub fn with_sampler(mut self, sampler: ActorRef<SamplerMessage>) -> Self {
		self.sampler = Some(sampler);
		self
	}

	pub fn with_drain(mut self, engine: StandardEngine, clock: Clock) -> Self {
		self.drain = Some((engine, clock));
		self
	}

	pub fn with_flush_interval(mut self, interval: Duration) -> Self {
		self.flush_interval_override = Some(interval);
		self
	}

	pub fn with_config(mut self, config: Arc<dyn GetConfig>) -> Self {
		self.config = Some(config);
		self
	}

	pub fn with_epoch_gauge(mut self, gauge: Arc<EpochGauge>) -> Self {
		self.epoch_gauge = Some(gauge);
		self
	}

	fn effective_interval(&self) -> Duration {
		self.flush_interval_override
			.or_else(|| {
				self.config.as_ref().map(|c| c.get_config_duration(ConfigKey::MetricsFlushInterval))
			})
			.unwrap_or_else(flush_interval_default)
	}

	fn process_multi_committed(&self, state: &mut MetricsFlushActorState, event: MultiCommittedEvent) {
		let version = *event.version();
		let writes = event.writes();
		let deletes = event.deletes();
		trace!(
			"Processing multi ops for version {:?}: {} writes, {} deletes",
			version,
			writes.len(),
			deletes.len(),
		);

		self.record_writes(state, writes, version).expect("metrics must read prior versions for write sizes");
		self.record_deletes(state, deletes, version)
			.expect("metrics must read prior versions for delete sizes");
		advance_version_max(&mut state.version_max, version);
	}

	fn process_multi_swept(&self, state: &mut MetricsFlushActorState, event: MultiSweptEvent) {
		let version = *event.version();
		let evictions = event.evictions();
		let persists = event.persists();
		trace!(
			"Processing multi sweep at version {:?}: {} evictions, {} persists",
			version,
			evictions.len(),
			persists.len(),
		);

		record_evictions(state, evictions);
		record_persists(state, persists);
		advance_version_max(&mut state.version_max, version);
	}

	#[inline]
	fn record_writes(
		&self,
		state: &mut MetricsFlushActorState,
		writes: &[MultiWrite],
		version: CommitVersion,
	) -> Result<(), ValueError> {
		let keys: Vec<EncodedKey> = writes
			.iter()
			.filter(|write| write.pre == PriorSize::Unknown)
			.map(|write| write.key.clone())
			.collect();
		let pre_sizes = self.read_prior_sizes(&keys, version)?;
		record_each_write(state, writes, &pre_sizes);
		Ok(())
	}

	#[inline]
	fn record_deletes(
		&self,
		state: &mut MetricsFlushActorState,
		deletes: &[MultiDelete],
		version: CommitVersion,
	) -> Result<(), ValueError> {
		let keys: Vec<EncodedKey> = deletes
			.iter()
			.filter(|delete| delete.pre == PriorSize::Unknown)
			.map(|delete| delete.key.clone())
			.collect();
		let pre_sizes = self.read_prior_sizes(&keys, version)?;
		for delete in deletes {
			state.storage_writer.record_delete(
				Tier::Buffer,
				delete.key.as_ref(),
				prior_size(delete.pre, &delete.key, &pre_sizes),
			);
		}
		Ok(())
	}

	#[inline]
	fn read_prior_sizes(
		&self,
		keys: &[EncodedKey],
		version: CommitVersion,
	) -> Result<HashMap<EncodedKey, u64>, ValueError> {
		let mut pre_sizes: HashMap<EncodedKey, u64> = HashMap::new();
		if version.0 > 0 && !keys.is_empty() {
			for (key, result) in
				self.resolver.get_versioned(&self.ctx, keys, CommitVersion(version.0 - 1))?
			{
				match result {
					VersionedGetResult::Value {
						value,
						..
					} => {
						pre_sizes.insert(key, value.len() as u64);
					}
					VersionedGetResult::Tombstone => {
						pre_sizes.insert(key, 0);
					}
					VersionedGetResult::NotFound => {}
				}
			}
		}
		Ok(pre_sizes)
	}
}

fn record_each_write(state: &mut MetricsFlushActorState, writes: &[MultiWrite], pre_sizes: &HashMap<EncodedKey, u64>) {
	for write in writes {
		let pre_value_bytes = prior_size(write.pre, &write.key, pre_sizes);
		state.storage_writer.record_write(Tier::Buffer, write.key.as_ref(), write.value_bytes, pre_value_bytes);
	}
}

#[inline]
fn prior_size(pre: PriorSize, key: &EncodedKey, pre_sizes: &HashMap<EncodedKey, u64>) -> Option<u64> {
	match pre {
		PriorSize::Known(size) => size,
		PriorSize::Unknown => pre_sizes.get(key).copied(),
	}
}

#[inline]
fn record_evictions(state: &mut MetricsFlushActorState, evictions: &[MultiEviction]) {
	for eviction in evictions {
		state.storage_writer.record_eviction(
			Tier::Buffer,
			eviction.key.as_ref(),
			eviction.value_bytes.as_bytes(),
			eviction.current,
		);
	}
}

#[inline]
fn record_persists(state: &mut MetricsFlushActorState, persists: &[MultiPersist]) {
	for persist in persists {
		state.storage_writer.record_write(
			Tier::Persistent,
			persist.key.as_ref(),
			persist.value_bytes.as_bytes(),
			None,
		);
	}
}

#[inline]
fn advance_version_max(version_max: &mut CommitVersion, version: CommitVersion) {
	if version > *version_max {
		*version_max = version;
	}
}

pub struct MetricsFlushActorState {
	storage_writer: StorageMetricsWriter<SingleStore>,
	version_max: CommitVersion,
	pending: Vec<RequestExecutedEvent>,
}

impl MetricsFlushActor {
	#[inline]
	fn flush(&self, state: &mut MetricsFlushActorState) {
		state.storage_writer.flush().expect("metrics flush must persist storage stats");
		let pending = mem::take(&mut state.pending);
		self.drain_request_history(pending).expect("metrics flush must append system::metric::request_history");
		self.drain_statement_metrics().expect("metrics flush must append system::metric::statement_stats");
		self.push_object_metrics();
		emit_stats_processed(&self.event_bus, &mut state.version_max);
	}

	fn push_object_metrics(&self) {
		let Some(sampler) = &self.sampler else {
			return;
		};
		let Some((engine, _)) = &self.drain else {
			return;
		};
		let mut query =
			engine.begin_query(IdentityId::system()).expect("metrics resolution transaction must begin");
		let mut txn = Transaction::Query(&mut query);
		let reader = MetricsReader::new(self.ctx.clone(), self.single_store.clone());
		let storage = storage_rows(&reader, &mut txn)
			.expect("storage census must complete; a partial one evicts live rows");
		let _ = sampler.send(SamplerMessage::Push {
			domain: MetricsDomain::Storage,
			surface: Surface::Current,
			rows: storage,
		});
		let flow_state = flow_state_rows(engine, &mut txn)
			.expect("flow state census must complete; a partial one evicts live rows");
		let _ = sampler.send(SamplerMessage::Push {
			domain: MetricsDomain::FlowState,
			surface: Surface::Current,
			rows: flow_state,
		});
	}

	#[inline]
	fn handle_tick(&self, state: &mut MetricsFlushActorState, ctx: &Context<MetricsMessage>) {
		self.flush(state);
		ctx.schedule_once(self.effective_interval(), || MetricsMessage::Tick(DateTime::from_nanos(0)));
	}
}

impl Actor for MetricsFlushActor {
	type Message = MetricsMessage;
	type State = MetricsFlushActorState;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		ctx.schedule_once(self.effective_interval(), || MetricsMessage::Tick(DateTime::from_nanos(0)));

		MetricsFlushActorState {
			storage_writer: StorageMetricsWriter::new(self.ctx.clone(), self.single_store.clone()),
			version_max: CommitVersion(0),
			pending: Vec::new(),
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			MetricsMessage::Tick(_) => self.handle_tick(state, ctx),
			MetricsMessage::Flush {
				waiter,
			} => {
				self.flush(state);
				waiter.notify();
			}
			MetricsMessage::RequestExecuted(event) => state.pending.push(event),
			MetricsMessage::MultiCommitted(event) => self.process_multi_committed(state, event),
			MetricsMessage::MultiSwept(event) => self.process_multi_swept(state, event),
			MetricsMessage::VersionEpochSampled(event) => {
				if let Some(gauge) = &self.epoch_gauge {
					gauge.record(*event.durable_samples(), *event.pruned());
				}
			}
		}
		Directive::Continue
	}

	fn post_stop(&self) {}
}

fn emit_stats_processed(event_bus: &EventBus, version_max: &mut CommitVersion) {
	if version_max.0 > 0 {
		event_bus.emit(MetricsProcessedEvent::new(*version_max));
		*version_max = CommitVersion(0);
	}
}

#[cfg(test)]
mod tests;
