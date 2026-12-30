// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The `/proc` metrics tree, driven end to end through the wired subsystem.
//!
//! Pins where kernel-sourced readings live: everything read from `/proc` or the cgroup filesystem answers under
//! `system::metric::proc`, and `system::metric::runtime` keeps only what the process computes about itself.
//! `::current` stays empty until a sampler tick runs, so positive assertions poll; absence assertions hold regardless
//! of timing.

use reifydb::{ConfigKey, Value};
#[cfg(target_os = "linux")]
use reifydb_sub_metrics::{domains::proc::process_memory_rows, framework::accumulator::MetricsRow};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(5);

fn db_with_fast_sampler() -> TestDb {
	TestDb::builder()
		.with_metrics()
		.running_clock()
		.with_config(ConfigKey::MetricsSampleInterval, Value::duration_milliseconds(10))
		.memory()
}

#[test]
fn every_proc_current_table_is_queryable() {
	// A namespace that bootstraps without its virtual table would fail only when someone queries it in production.
	let db = db_with_fast_sampler();

	for path in [
		"system::metric::proc::process::io::current",
		"system::metric::proc::process::memory::current",
		"system::metric::proc::process::sched::current",
		"system::metric::proc::cgroup::io::current",
		"system::metric::proc::cgroup::memory::current",
		"system::metric::proc::cgroup::cpu::current",
		"system::metric::proc::cgroup::pressure::current",
	] {
		db.query(&format!("from {path}"));
	}
}

#[cfg(target_os = "linux")]
#[test]
fn process_io_publishes_one_row_carrying_the_write_amplification_inputs() {
	// wchar and write_bytes are the two halves of the amplification ratio, so either one missing makes it
	// uncomputable.
	let db = db_with_fast_sampler();

	assert_eq!(
		db.await_row_count_advancing("from system::metric::proc::process::io::current", 1, TIMEOUT),
		1,
		"process io must publish exactly one row for the process"
	);
	assert_eq!(
		db.row_count("from system::metric::proc::process::io::current filter { rchar > 0 }"),
		1,
		"a running database has read bytes, so rchar must be populated"
	);
	db.query("from system::metric::proc::process::io::current map { wchar, write_bytes, cancelled_write_bytes }");
}

#[cfg(target_os = "linux")]
#[test]
fn process_memory_carries_the_resident_set_that_left_the_runtime_domain() {
	// The move is only complete if the reading survives it; a bootstrapped but unfed table is the silent failure.
	let db = db_with_fast_sampler();

	assert_eq!(
		db.await_row_count_advancing(
			"from system::metric::proc::process::memory::current filter { rss_total > 0 }",
			1,
			TIMEOUT
		),
		1,
		"resident set size must be published under proc::process::memory"
	);
}

#[cfg(target_os = "linux")]
#[test]
fn process_sched_reports_the_open_file_count_against_its_limit() {
	// An fd leak is only visible as a fraction of the limit, so the ceiling must travel with the count.
	let db = db_with_fast_sampler();

	assert_eq!(
		db.await_row_count_advancing(
			"from system::metric::proc::process::sched::current filter { open_files > 0 and max_open_files > 0 }",
			1,
			TIMEOUT
		),
		1,
		"open file count and its soft limit must both be published"
	);
}

#[test]
fn no_proc_reading_is_left_behind_in_the_runtime_memory_domain() {
	// runtime holds what the process computes about itself; a kernel-sourced row there means the split leaked.
	let db = db_with_fast_sampler();

	db.await_row_count_advancing("from system::metric::runtime::memory::current", 1, TIMEOUT);

	for metric in ["rss_total_bytes", "rss_anon_bytes", "rss_file_bytes", "pss_bytes", "uss_bytes", "thread_count"]
	{
		assert_eq!(
			db.row_count(&format!(
				"from system::metric::runtime::memory::current filter {{ metric == \"{metric}\" }}"
			)),
			0,
			"{metric} is read from /proc and must not be published under runtime"
		);
	}
}

#[test]
fn the_allocator_readings_stay_in_the_runtime_memory_domain() {
	// The split moves the kernel's numbers out, not the process's own; losing these would gut the memory domain.
	let db = db_with_fast_sampler();

	assert!(
		db.await_row_count_advancing(
			"from system::metric::runtime::memory::current filter { scope == \"allocator\" }",
			1,
			TIMEOUT
		) > 0,
		"allocator readings are not sourced from /proc and must stay under runtime"
	);
}

#[cfg(target_os = "linux")]
#[test]
fn process_memory_carries_the_smaps_readings_only_on_ticks_that_read_smaps() {
	// Skipped ticks must leave pss and uss as none, never a stale or zero reading; the status readings never skip.
	let metrics = |rows: Vec<MetricsRow>| -> Vec<&'static str> {
		assert_eq!(rows.len(), 1, "process memory publishes exactly one row");
		rows[0].measures.iter().map(|measure| measure.metric).collect()
	};
	let read = metrics(process_memory_rows(true));
	let skipped = metrics(process_memory_rows(false));

	for smaps in ["pss", "private_dirty", "private_clean", "uss"] {
		assert!(read.contains(&smaps), "{smaps} must be published when smaps is read");
		assert!(!skipped.contains(&smaps), "{smaps} must be absent when smaps is skipped");
	}
	for status in ["rss_total", "rss_anon", "vm_size", "threads"] {
		assert!(skipped.contains(&status), "{status} comes from /proc/self/status and must be read every tick");
	}
}
