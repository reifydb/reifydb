// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Every registered reporter must be readable with RQL through `system::metric::instrument::current` in the
//! uniform ts/scope/metric/value/unit/kind shape, histograms flattened to six scalar rows. Driven end to end so
//! the registration, the sampler and the cache-backed `::current` are all exercised on the real path.

use reifydb::{ConfigKey, Value};
use reifydb_profiler::category::ALL_CATEGORIES;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(5);

#[test]
fn instruments_current_serves_every_registered_reporter() {
	let db = TestDb::builder()
		.with_metrics()
		.running_clock()
		.with_profiler(|c| c)
		.with_config(ConfigKey::MetricsSampleInterval, Value::duration_milliseconds(10))
		.memory();

	let expected = ALL_CATEGORIES.len() * 5 + 3;
	let all = db.await_row_count_advancing("from system::metric::instrument::current", expected, TIMEOUT);
	assert_eq!(all, expected, "every instrument must appear; a missing one silently vanishes from the surface");

	assert_eq!(
		db.row_count(
			"from system::metric::instrument::current filter { scope == \"profiler.query.duration_us\" }"
		),
		5,
		"one histogram must serve exactly count/sum/p50/p95/p100 rows",
	);
}
