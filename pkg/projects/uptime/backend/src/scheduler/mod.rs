// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb::value::value::{datetime::DateTime, duration::Duration, uuid::Uuid7};
use tokio::{
	select,
	sync::watch,
	time::{MissedTickBehavior, interval},
};
use tracing::warn;

use crate::{
	state::AppState,
	store,
	store::{MonitorRegionRow, MonitorRow},
};

const MIN_INTERVAL: Duration = Duration::from_seconds_const(5);

const MIN_TIMEOUT: Duration = Duration::from_seconds_const(1);

fn bounded_interval(interval: Duration) -> Duration {
	interval.max(MIN_INTERVAL)
}

pub fn bounded_timeout(timeout: Duration, interval: Duration) -> Duration {
	timeout.clamp(MIN_TIMEOUT, bounded_interval(interval))
}

pub async fn run(st: AppState, mut shutdown: watch::Receiver<bool>) {
	#[allow(clippy::disallowed_types)]
	let mut tick = interval(Duration::from_seconds(2).unwrap().to_std());
	tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

	let mut in_flight: HashMap<(Uuid7, Uuid7), i64> = HashMap::new();

	loop {
		select! {
			_ = tick.tick() => {}
			_ = shutdown.changed() => break,
		}

		let assignments = match store::all_monitor_regions(&st).await {
			Ok(assignments) => assignments,
			Err(e) => {
				warn!("scheduler failed to load monitor regions: {e:?}");
				continue;
			}
		};
		let monitors = match store::enabled_monitors(&st).await {
			Ok(monitors) => monitors,
			Err(e) => {
				warn!("scheduler failed to load monitors: {e:?}");
				continue;
			}
		};
		let monitor_map: HashMap<Uuid7, MonitorRow> = monitors.into_iter().map(|m| (m.id, m)).collect();

		let now_nanos = st.clock.now().to_nanos();
		for (assignment, monitor) in schedule_due(&assignments, &monitor_map, &mut in_flight, now_nanos) {
			let job_id = Uuid7::generate(&st.clock, &st.rng);
			if let Err(e) =
				store::enqueue_job(&st, job_id, assignment.monitor_id, assignment.region_id).await
			{
				in_flight.remove(&(assignment.monitor_id, assignment.region_id));
				warn!("scheduler failed to enqueue job for {}: {e:?}", monitor.name);
			}
		}
	}
}

fn schedule_due<'a>(
	assignments: &'a [MonitorRegionRow],
	monitors: &'a HashMap<Uuid7, MonitorRow>,
	in_flight: &mut HashMap<(Uuid7, Uuid7), i64>,
	now_nanos: i64,
) -> Vec<(&'a MonitorRegionRow, &'a MonitorRow)> {
	let active: HashSet<(Uuid7, Uuid7)> = assignments.iter().map(|a| (a.monitor_id, a.region_id)).collect();
	in_flight.retain(|key, _| active.contains(key));

	let mut scheduled = Vec::new();
	for assignment in assignments {
		let Some(monitor) = monitors.get(&assignment.monitor_id).filter(|m| m.owner == assignment.owner) else {
			continue;
		};
		let key = (assignment.monitor_id, assignment.region_id);
		let interval = bounded_interval(monitor.interval);
		let interval_nanos = interval.as_nanos().unwrap_or(i64::MAX);

		if let Some(&enqueued_at) = in_flight.get(&key) {
			let reported = assignment
				.last_checked_at
				.as_ref()
				.map(|d| d.to_nanos())
				.is_some_and(|last| last >= enqueued_at);
			let stale = now_nanos.saturating_sub(enqueued_at) > interval_nanos;
			if reported || stale {
				in_flight.remove(&key);
			} else {
				continue;
			}
		}

		if !due(assignment.last_checked_at.as_ref(), &interval, now_nanos) {
			continue;
		}
		in_flight.insert(key, now_nanos);
		scheduled.push((assignment, monitor));
	}
	scheduled
}

fn due(last_checked_at: Option<&DateTime>, interval: &Duration, now_nanos: i64) -> bool {
	let Some(last) = last_checked_at else {
		return true;
	};
	let last_nanos = last.to_nanos();
	let interval_nanos = interval.as_nanos().unwrap_or(i64::MAX);
	now_nanos.saturating_sub(last_nanos) >= interval_nanos
}

#[cfg(test)]
mod tests;
