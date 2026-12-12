// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The profiler reader must hand out everything recorded since it was last taken, not just the sample window
//! that happens to be open. Driven end to end because the window is filled by the collector actor's publish tick.

use std::sync::Arc;

use reifydb::{
	ConfigKey, Value, WithSubsystem, embedded as db_embedded,
	sub_metrics::profiler::{actor::ProfilerMessage, subsystem::ProfilerSubsystem},
	testing::db::TestDb,
};
use reifydb_profiler::{
	category::{CATEGORY_COUNT, ProfilerCategory},
	record::MinimalSpanRecord,
	scope::ScopeId,
	summary::{CategorySummary, ProfilerSummary},
};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(10);
const CALLSITE: u64 = u64::MAX;

fn record_span(db: &TestDb, duration_us: u32) {
	let summary = ProfilerSummary {
		scope_id: ScopeId(1),
		scope_name: "test",
		started_at_nanos: 0,
		total_duration: Duration::from_micros_infallible(duration_us as u64),
		records: vec![MinimalSpanRecord::new(ProfilerCategory::Flow, CALLSITE, duration_us)],
		per_category: [CategorySummary::default(); CATEGORY_COUNT],
		interner: None,
	};
	let profiler = db.subsystem::<ProfilerSubsystem>().expect("profiler subsystem");
	let collector = profiler.collector().expect("profiler collector");
	assert!(collector.send(ProfilerMessage::ScopeClosed(Arc::new(summary))).is_ok(), "collector must be alive");
}

fn await_published_calls(db: &TestDb, calls: u64) {
	let rql = format!(
		"from system::metric::profiler::span::total filter {{ span_name == \"flow\" and calls == {calls} }}"
	);
	assert_eq!(db.await_row_count(&rql, 1, TIMEOUT), 1, "the collector never published {calls} calls");
}

#[test]
fn take_covers_every_sample_window_since_the_last_take() {
	// Each span is published in its own sample window before the next one is recorded. A reader over the live
	// window would have lost the slow first span, which is exactly the spike the profile log must show.
	let db = TestDb::from(
		db_embedded::memory()
			.with_profiler(|c| c)
			.with_config(ConfigKey::MetricsSampleInterval, Value::duration_milliseconds(10))
			.build()
			.expect("build"),
	);
	let reader = db.subsystem::<ProfilerSubsystem>().expect("profiler subsystem").reader();

	record_span(&db, 160_000);
	await_published_calls(&db, 1);
	record_span(&db, 1_000);
	await_published_calls(&db, 2);

	let taken = reader.take();
	assert_eq!(taken.len(), 1);
	assert_eq!(taken[0].calls, 2);
	assert_eq!(taken[0].total_us, 161_000);
	assert_eq!(taken[0].self_us, 161_000);
	assert_eq!(taken[0].histogram.total_count(), 2);

	assert!(reader.take().is_empty(), "a second take must not repeat spans already handed out");

	record_span(&db, 2_000);
	await_published_calls(&db, 3);
	let taken = reader.take();
	assert_eq!(taken.len(), 1);
	assert_eq!(taken[0].calls, 1, "a take must hold only what was recorded since the previous one");
	assert_eq!(taken[0].total_us, 2_000);
}
