// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_engine::engine::StandardEngine;
use reifydb_profiler::{
	callsite,
	category::ProfilerCategory,
	intern::DimInterner,
	record::{MinimalSpanRecord, SpanIdent, extras::Extras},
	summary::ProfilerSummary,
};
use reifydb_runtime::{
	actor::{
		context::Context,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
	sync::rwlock::RwLock,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};

use super::{accumulator::ProfilerAccumulator, instruments::ProfilerInstruments, publish::spans_columns};
use crate::framework::{current::CurrentCache, snapshot_rows, spec::MetricsDomain, split_for_commit};

#[allow(dead_code)]
const _ASSERT_EXTRAS: usize = Extras::MAX.count();

#[derive(Clone)]
pub enum ProfilerMessage {
	ScopeClosed(Arc<ProfilerSummary>),
	ScopeBatch(Arc<ProfilerSummary>),
	Wire {
		current_cache: CurrentCache,
		total_cache: CurrentCache,
		interval: Duration,
		snapshot_interval: Option<Duration>,
		engine: StandardEngine,
	},
	Tick,
}

pub struct ProfilerCollectorActor {
	accumulator: Arc<RwLock<ProfilerAccumulator>>,
	log_window: Arc<RwLock<ProfilerAccumulator>>,
	interner: Arc<DimInterner>,
	instruments: Arc<ProfilerInstruments>,
	total_capacity: usize,
	clock: Clock,
}

struct PublishTargets {
	current_cache: CurrentCache,
	total_cache: CurrentCache,
	interval: Duration,
	snapshot_interval: Option<Duration>,
	engine: StandardEngine,
}

pub struct ProfilerActorState {
	processed_summaries: u64,
	processed_batches: u64,
	processed_records: u64,
	total: ProfilerAccumulator,
	targets: Option<PublishTargets>,
	last_snapshot: Option<DateTime>,
}

impl ProfilerCollectorActor {
	pub fn new(
		accumulator: Arc<RwLock<ProfilerAccumulator>>,
		log_window: Arc<RwLock<ProfilerAccumulator>>,
		interner: Arc<DimInterner>,
		instruments: Arc<ProfilerInstruments>,
		total_capacity: usize,
		clock: Clock,
	) -> Self {
		Self {
			accumulator,
			log_window,
			interner,
			instruments,
			total_capacity,
			clock,
		}
	}

	fn apply_summary(&self, summary: &ProfilerSummary, state: &mut ProfilerActorState) {
		let mut acc = self.accumulator.write();
		for record in &summary.records {
			let category = record.category();
			let ident = SpanIdent::new(category, record.callsite_id, record.dim_indices);
			let span_name =
				callsite::resolve(record.callsite_id).unwrap_or_else(|| span_name_for(category));
			acc.upsert(
				ident,
				span_name,
				record.duration_us,
				record.self_us,
				&record.extras,
				&self.interner,
			);
			state.processed_records = state.processed_records.saturating_add(1);
		}
	}

	fn publish(&self, state: &mut ProfilerActorState) -> Result<(), ValueError> {
		let Some(targets) = &state.targets else {
			return Ok(());
		};
		let drained = self.accumulator.write().drain();
		let mut window_records: Vec<_> = drained.iter().map(|(_, record)| record.clone()).collect();
		let now = self.clock.now();
		let (current_layout, current_rows) = spans_columns(&mut window_records, now)?;
		if self.snapshot_due(targets, state.last_snapshot, now) {
			append_spans_snapshot(&targets.engine, &current_layout, &current_rows)?;
			state.last_snapshot = Some(now);
		}
		targets.current_cache.store(current_layout, current_rows);
		let mut log_window = self.log_window.write();
		for (ident, record) in drained {
			log_window.absorb(ident, record.clone());
			state.total.absorb(ident, record);
		}
		drop(log_window);
		let mut total_records = state.total.all();
		let (total_layout, total_rows) = spans_columns(&mut total_records, now)?;
		targets.total_cache.store(total_layout, total_rows);
		Ok(())
	}

	fn snapshot_due(&self, targets: &PublishTargets, last: Option<DateTime>, now: DateTime) -> bool {
		let Some(interval) = targets.snapshot_interval else {
			return false;
		};
		match last {
			None => true,
			Some(last) => {
				now.to_nanos().saturating_sub(last.to_nanos())
					>= i64::try_from(interval.to_std().as_nanos()).unwrap_or(i64::MAX)
			}
		}
	}
}

fn append_spans_snapshot(engine: &StandardEngine, layout: &RowLayout, rows: &[Row]) -> Result<(), ValueError> {
	if rows.is_empty() {
		return Ok(());
	}
	let Some(path) = MetricsDomain::ProfilerSpans.snapshots_path() else {
		return Ok(());
	};
	for batch in split_for_commit(engine, snapshot_rows(layout, rows)) {
		let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
		builder.series(path).rows(batch).done();
		builder.execute().map_err(|mut e| {
			e.0.notes.push(format!("appending the {path} snapshot"));
			e
		})?;
	}
	Ok(())
}

fn span_name_for(category: ProfilerCategory) -> &'static str {
	match category {
		ProfilerCategory::Query => "query",
		ProfilerCategory::Txn => "txn",
		ProfilerCategory::Storage => "storage",
		ProfilerCategory::Plan => "plan",
		ProfilerCategory::Flow => "flow",
		ProfilerCategory::EphemeralSubscription => "ephemeral_subscription",
		ProfilerCategory::Server => "server",
		ProfilerCategory::Wire => "wire",
		ProfilerCategory::Auth => "auth",
		ProfilerCategory::Catalog => "catalog",
		ProfilerCategory::Engine => "engine",
		ProfilerCategory::Mutate => "mutate",
		ProfilerCategory::Transport => "transport",
		ProfilerCategory::Task => "task",
		ProfilerCategory::Policy => "policy",
		ProfilerCategory::ExternC => "extern_c",
		ProfilerCategory::Cache => "cache",
		ProfilerCategory::RowShape => "row_shape",
		ProfilerCategory::Api => "api",
		ProfilerCategory::Actor => "actor",
		ProfilerCategory::Lifecycle => "lifecycle",
		ProfilerCategory::Queue => "queue",
	}
}

impl Actor for ProfilerCollectorActor {
	type Message = ProfilerMessage;
	type State = ProfilerActorState;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		ProfilerActorState {
			processed_summaries: 0,
			processed_batches: 0,
			processed_records: 0,
			total: ProfilerAccumulator::new(self.total_capacity, Arc::clone(&self.instruments)),
			targets: None,
			last_snapshot: None,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			ProfilerMessage::ScopeClosed(summary) => {
				self.apply_summary(&summary, state);
				state.processed_summaries = state.processed_summaries.saturating_add(1);
			}
			ProfilerMessage::ScopeBatch(summary) => {
				self.apply_summary(&summary, state);
				state.processed_batches = state.processed_batches.saturating_add(1);
			}
			ProfilerMessage::Wire {
				current_cache,
				total_cache,
				interval,
				snapshot_interval,
				engine,
			} => {
				let schedule = state.targets.is_none();
				state.targets = Some(PublishTargets {
					current_cache,
					total_cache,
					interval,
					snapshot_interval,
					engine,
				});
				if schedule {
					ctx.schedule_once(interval, || ProfilerMessage::Tick);
				}
			}
			ProfilerMessage::Tick => {
				if let Err(error) = self.publish(state) {
					panic!("profiler publish failed: {error}");
				}
				if let Some(targets) = &state.targets {
					ctx.schedule_once(targets.interval, || ProfilerMessage::Tick);
				}
			}
		}
		Directive::Continue
	}

	fn post_stop(&self) {}
}

pub fn observe_record(instruments: &ProfilerInstruments, record: &MinimalSpanRecord) {
	instruments.histogram_for(record.category()).observe(record.duration_us as f64);
}
