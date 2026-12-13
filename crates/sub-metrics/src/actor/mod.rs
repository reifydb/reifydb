// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_core::{
	actors::metrics::MetricsMessage,
	event::metric::RequestExecutedEvent,
	interface::catalog::config::{ConfigKey, GetConfig},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::{
	actor::{
		context::Context,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
};
use reifydb_value::value::{datetime::DateTime, duration::Duration};

use crate::{accumulator::StatementMetricsAccumulator, domains::epoch::EpochGauge};

mod history;

fn flush_interval_default() -> Duration {
	Duration::from_seconds(10).unwrap()
}

pub struct MetricsFlushActor {
	accumulator: Arc<StatementMetricsAccumulator>,
	drain: Option<(StandardEngine, Clock)>,
	config: Option<Arc<dyn GetConfig>>,
	flush_interval_override: Option<Duration>,
	epoch_gauge: Option<Arc<EpochGauge>>,
}

impl MetricsFlushActor {
	pub fn new(accumulator: Arc<StatementMetricsAccumulator>) -> Self {
		Self {
			accumulator,
			drain: None,
			config: None,
			flush_interval_override: None,
			epoch_gauge: None,
		}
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
}

pub struct MetricsFlushActorState {
	pending: Vec<RequestExecutedEvent>,
}

impl MetricsFlushActor {
	#[inline]
	fn flush(&self, state: &mut MetricsFlushActorState) {
		let pending = mem::take(&mut state.pending);
		self.drain_request_history(pending).expect("metrics flush must append system::metric::request_history");
		self.drain_statement_metrics().expect("metrics flush must append system::metric::statement_stats");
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

#[cfg(test)]
mod tests;
