// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	default,
	lifecycle::metrics::LifecycleMetrics,
	metrics::sample::{MetricKind, MetricsSample, Reading},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		reply::Reply,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
};
use reifydb_store_multi::MultiStore;
use reifydb_store_operator::store::OperatorStore;
use reifydb_store_single::SingleStore;
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	error::ValueError,
	value::{Value, datetime::DateTime, duration::Duration, identity::IdentityId},
};

use crate::{
	domains::{
		epoch::EpochGauge,
		proc::{
			cgroup_cpu_rows, cgroup_io_rows, cgroup_memory_rows, cgroup_pressure_rows, process_io_rows,
			process_memory_rows, process_sched_rows,
		},
		runtime::collect::{Collectors, collect_memory, collect_mvcc, collect_operators},
	},
	framework::{
		accumulator::{Measure, MetricsAccumulator, MetricsRow, PublishedSurface},
		snapshot_rows,
		spec::{MetricsDomain, Surface},
		surfaces::MetricsSurfaces,
	},
	sampler::{
		engine_rows::{epoch_rows, event_time_rows, latency_rows, lifecycle_rows, sweep_markers},
		store_rows::{
			multi_commit_rows, multi_object_rows, multi_persistent_rows, multi_point_rows,
			multi_range_rows, operator_persistent_rows, operator_range_keyspace_rows, single_commit_rows,
			single_persistent_rows,
		},
	},
};

mod engine_rows;
mod store_rows;

const SMAPS_INTERVAL: Duration = if default::TESTING {
	default::metrics::SMAPS_INTERVAL_TESTING
} else {
	default::metrics::SMAPS_INTERVAL
};

pub enum SamplerMessage {
	Tick {
		ack: Option<Reply<()>>,
	},
}

pub struct MetricsSamplerActor {
	collectors: Collectors,
	multi_store: MultiStore,
	single_store: SingleStore,
	operator_store: OperatorStore,
	lifecycle_metrics: LifecycleMetrics,
	epoch_gauge: Arc<EpochGauge>,
	surfaces: Arc<MetricsSurfaces>,
	clock: Clock,
	interval: Duration,
	snapshot_interval: Option<Duration>,
}

pub struct SamplerState {
	accumulator: MetricsAccumulator,
	last_snapshot: Option<DateTime>,
	last_smaps: Option<DateTime>,
}

fn smaps_due(last: Option<DateTime>, now: DateTime) -> bool {
	match last {
		None => true,
		Some(last) => {
			now.to_nanos().saturating_sub(last.to_nanos())
				>= i64::try_from(SMAPS_INTERVAL.to_std().as_nanos()).unwrap_or(i64::MAX)
		}
	}
}

impl MetricsSamplerActor {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		collectors: Collectors,
		multi_store: MultiStore,
		single_store: SingleStore,
		operator_store: OperatorStore,
		lifecycle_metrics: LifecycleMetrics,
		epoch_gauge: Arc<EpochGauge>,
		surfaces: Arc<MetricsSurfaces>,
		clock: Clock,
		interval: Duration,
		snapshot_interval: Option<Duration>,
	) -> Self {
		Self {
			collectors,
			multi_store,
			single_store,
			operator_store,
			lifecycle_metrics,
			epoch_gauge,
			surfaces,
			clock,
			interval,
			snapshot_interval,
		}
	}

	fn snapshot_due(&self, state: &SamplerState, now: DateTime) -> bool {
		let Some(interval) = self.snapshot_interval else {
			return false;
		};
		match state.last_snapshot {
			None => true,
			Some(last) => {
				now.to_nanos().saturating_sub(last.to_nanos())
					>= i64::try_from(interval.to_std().as_nanos()).unwrap_or(i64::MAX)
			}
		}
	}

	fn append_snapshot(&self, published: &PublishedSurface) -> Result<(), ValueError> {
		let Some(path) = published.domain.snapshots_path() else {
			return Ok(());
		};
		if published.rows.is_empty() {
			return Ok(());
		}
		let mut builder = self.collectors.engine.bulk_insert_unchecked(IdentityId::system());
		builder.series(path).rows(snapshot_rows(&published.layout, &published.rows)).done();
		builder.execute().map_err(|mut e| {
			e.0.notes.push(format!("appending the {path} snapshot"));
			e
		})?;
		Ok(())
	}

	fn sample_and_publish(&self, state: &mut SamplerState) -> Result<(), ValueError> {
		let started = self.clock.now();
		let read_smaps = smaps_due(state.last_smaps, started);
		if read_smaps {
			state.last_smaps = Some(started);
		}
		let accumulator = &mut state.accumulator;
		accumulator.push(
			MetricsDomain::RuntimeMemory,
			Surface::Current,
			long_rows(collect_memory(&self.collectors)),
		);
		accumulator.push(
			MetricsDomain::RuntimeMvcc,
			Surface::Current,
			long_rows(collect_mvcc(&self.collectors)),
		);
		accumulator.push(
			MetricsDomain::RuntimeOperators,
			Surface::Current,
			long_rows(collect_operators(&self.collectors)),
		);
		accumulator.push(MetricsDomain::ProcProcessIo, Surface::Current, process_io_rows());
		accumulator.push(MetricsDomain::ProcProcessMemory, Surface::Current, process_memory_rows(read_smaps));
		accumulator.push(MetricsDomain::ProcProcessSched, Surface::Current, process_sched_rows());
		accumulator.push(MetricsDomain::ProcCgroupIo, Surface::Current, cgroup_io_rows());
		accumulator.push(MetricsDomain::ProcCgroupMemory, Surface::Current, cgroup_memory_rows());
		accumulator.push(MetricsDomain::ProcCgroupCpu, Surface::Current, cgroup_cpu_rows());
		accumulator.push(MetricsDomain::ProcCgroupPressure, Surface::Current, cgroup_pressure_rows());
		accumulator.push(
			MetricsDomain::Instruments,
			Surface::Current,
			long_rows(self.collectors.registry.read_reporters_windowed()),
		);
		accumulator.push(
			MetricsDomain::Instruments,
			Surface::Total,
			long_rows(self.collectors.registry.read_reporters()),
		);
		accumulator.push(
			MetricsDomain::StoreMultiCommit,
			Surface::Current,
			multi_commit_rows(&self.multi_store),
		);
		accumulator.push(MetricsDomain::StoreMultiRange, Surface::Current, multi_range_rows(&self.multi_store));
		accumulator.push(MetricsDomain::StoreMultiPoint, Surface::Current, multi_point_rows(&self.multi_store));
		accumulator.push(
			MetricsDomain::StoreMultiPersistent,
			Surface::Current,
			multi_persistent_rows(&self.multi_store),
		);
		accumulator.push(
			MetricsDomain::StoreMultiObject,
			Surface::Current,
			multi_object_rows(&self.multi_store),
		);
		accumulator.push(
			MetricsDomain::StoreSingleCommit,
			Surface::Current,
			single_commit_rows(&self.single_store),
		);
		accumulator.push(
			MetricsDomain::StoreSinglePersistent,
			Surface::Current,
			single_persistent_rows(&self.single_store),
		);
		accumulator.push(
			MetricsDomain::StoreOperatorRangeKeyspace,
			Surface::Current,
			operator_range_keyspace_rows(&self.operator_store),
		);
		accumulator.push(
			MetricsDomain::StoreOperatorPersistent,
			Surface::Current,
			operator_persistent_rows(&self.operator_store),
		);
		accumulator.push(
			MetricsDomain::Epoch,
			Surface::Current,
			epoch_rows(&self.collectors.engine, &self.epoch_gauge),
		);
		accumulator.push(MetricsDomain::Lifecycle, Surface::Current, lifecycle_rows(&self.lifecycle_metrics));
		accumulator.replace(
			MetricsDomain::LifecycleEventTime,
			Surface::Current,
			event_time_rows(&self.collectors.engine)?,
		);
		accumulator.replace(
			MetricsDomain::FlowLatency,
			Surface::Current,
			latency_rows(&self.collectors.engine)?,
		);
		sweep_markers(&self.collectors.engine);

		let now = self.clock.now();
		let snapshot_due = self.snapshot_due(state, now);
		let rolled = state.accumulator.roll(now)?;
		for published in rolled {
			let every_tick = self.snapshot_interval.is_some() && published.domain.snapshot_every_tick();
			if (snapshot_due || every_tick) && published.surface == Surface::Current {
				self.append_snapshot(&published)?;
			}
			self.surfaces.store(published);
		}
		if snapshot_due {
			state.last_snapshot = Some(now);
		}
		Ok(())
	}
}

impl Actor for MetricsSamplerActor {
	type Message = SamplerMessage;
	type State = SamplerState;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		ctx.schedule_once(self.interval, || SamplerMessage::Tick {
			ack: None,
		});
		SamplerState {
			accumulator: MetricsAccumulator::new(MetricsDomain::ALL.map(MetricsDomain::spec)),
			last_snapshot: None,
			last_smaps: None,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			SamplerMessage::Tick {
				ack,
			} => {
				self.sample_and_publish(state).expect(
					"metrics sample must publish; a rejected column means a domain writes a type its spec does not declare",
				);
				ctx.schedule_once(self.interval, || SamplerMessage::Tick {
					ack: None,
				});
				if let Some(ack) = ack {
					ack.send(());
				}
			}
		}
		Directive::Continue
	}

	fn post_stop(&self) {}
}

fn long_rows(samples: Vec<MetricsSample>) -> Vec<MetricsRow> {
	samples.into_iter()
		.map(|sample| MetricsRow {
			dimensions: vec![Value::Utf8(sample.scope.into_owned())],
			measures: vec![Measure {
				metric: sample.metric,
				reading: sample.reading,
				kind: sample.kind,
			}],
		})
		.collect()
}

fn level_count(metric: &'static str, value: u64) -> Measure {
	Measure {
		metric,
		reading: Reading::Count(Count::new(value)),
		kind: MetricKind::Level,
	}
}

fn counter_count(metric: &'static str, value: u64) -> Measure {
	Measure {
		metric,
		reading: Reading::Count(Count::new(value)),
		kind: MetricKind::Counter,
	}
}

fn level_ratio(metric: &'static str, ratio: f64) -> Measure {
	Measure {
		metric,
		reading: Reading::Ratio(ratio),
		kind: MetricKind::Level,
	}
}

fn level_bytes(metric: &'static str, bytes: ByteSize) -> Measure {
	Measure {
		metric,
		reading: Reading::Bytes(bytes),
		kind: MetricKind::Level,
	}
}

fn level_duration(metric: &'static str, duration: Duration) -> Measure {
	Measure {
		metric,
		reading: Reading::Duration(duration),
		kind: MetricKind::Level,
	}
}

#[cfg(test)]
mod tests;
