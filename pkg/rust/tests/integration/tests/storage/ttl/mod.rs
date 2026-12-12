// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod ring_buffer;
mod series;
mod table;

use reifydb::{
	Clock, ConfigKey, MockClock, RuntimeConfig, SqliteConfig, Value, embedded, testing::db::TestDb,
	value::value::duration::Duration,
};

pub const TTL_SECS: u64 = 1;

pub const STRADDLE_TTL_SECS: u64 = 10;

pub const EVICT_TIMEOUT: Duration = Duration::from_seconds_const(30);

pub const DRAIN_TIMEOUT: Duration = Duration::from_seconds_const(90);

pub const PARTITIONS: usize = 64;
pub const BACKLOG_ROWS: usize = 8;

const START_MILLIS: u64 = 1_700_000_000_000;

const TICK_MILLIS: u64 = 1_000;

pub fn ttl_db(path: impl AsRef<std::path::Path>, extra: impl IntoIterator<Item = (ConfigKey, Value)>) -> TestDb {
	// Without the production evict budget a drain needs 1024x the ticks; overrides must replace, not repeat.
	let overrides: Vec<(ConfigKey, Value)> = extra.into_iter().collect();
	let mut configs: Vec<(ConfigKey, Value)> = vec![
		(ConfigKey::LifecycleStartupDelay, Value::duration_seconds(1)),
		(ConfigKey::ExpireInterval, Value::duration_seconds(1)),
		(ConfigKey::EpochBucketInterval, Value::duration_seconds(1)),
		(ConfigKey::MultiFlushInterval, Value::duration_seconds(1)),
		(ConfigKey::ExpireBatchSize, ConfigKey::ExpireBatchSize.production_value()),
		(ConfigKey::ExpireMaxBatchesPerTick, ConfigKey::ExpireMaxBatchesPerTick.production_value()),
	]
	.into_iter()
	.filter(|(key, _)| !overrides.iter().any(|(over, _)| over == key))
	.collect();
	configs.extend(overrides);
	let clock = Clock::Mock(MockClock::from_millis(START_MILLIS));
	TestDb::from(
		embedded::sqlite(SqliteConfig::new(path))
			.with_runtime_config(RuntimeConfig::default().clock(clock))
			.with_configs(configs)
			.build()
			.unwrap(),
	)
}

pub fn one_row_per_tick() -> [(ConfigKey, Value); 2] {
	[(ConfigKey::ExpireBatchSize, Value::Uint64(1)), (ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(1))]
}

pub fn backlog(target: &str, prefix: &str) -> String {
	let values: Vec<String> = (0..BACKLOG_ROWS).map(|n| format!("{{ {prefix}n: {n} }}")).collect();
	format!("insert {target} [{}]", values.join(", "))
}

pub fn spread(target: &str, prefix: &str, tag: &str, partitions: usize, base: usize) -> String {
	let values: Vec<String> = (0..partitions)
		.flat_map(|p| (0..2).map(move |r| format!("{{ {prefix}p: \"{tag}_{p}\", n: {} }}", base + p * 2 + r)))
		.collect();
	format!("insert {target} [{}]", values.join(", "))
}

fn await_ticked(db: &TestDb, rql: &str, want: usize, budget: Duration) -> usize {
	// One mock second fires exactly one expire tick, so a drain still pays its per-tick budget.
	let lifecycle = db.progress().lifecycle().expect("ttl tests need the lifecycle subsystem");
	lifecycle.settle();
	for _ in 0..budget.to_std().as_secs() {
		let got = db.row_count(rql);
		if got == want {
			return got;
		}
		db.mock_clock().advance_millis(TICK_MILLIS);
		lifecycle.settle();
	}
	db.row_count(rql)
}

pub fn flush_to_disk(db: &TestDb) {
	db.engine().multi().store().flush_pending_blocking();
}

pub fn settle(db: &TestDb) {
	db.progress().lifecycle().expect("ttl tests need the lifecycle subsystem").settle();
}

pub fn await_drained(db: &TestDb, rql: &str, want: usize) {
	let got = await_ticked(db, rql, want, DRAIN_TIMEOUT);
	assert_eq!(got, want, "`{rql}` must reach {want} rows even when the tick budget forces many passes");
}

pub fn age_past_ttl(db: &TestDb) {
	age_past(db, TTL_SECS);
}

pub fn age_past(db: &TestDb, secs: u64) {
	db.mock_clock().advance_millis(secs * 1000 + 500);
}

pub fn await_evicted(db: &TestDb, rql: &str, want: usize) {
	let got = await_ticked(db, rql, want, EVICT_TIMEOUT);
	assert_eq!(got, want, "`{rql}` must settle at {want} rows once the evictor has run");
}

pub fn seed_canary(db: &TestDb) {
	db.admin("create table test::canary { n: int32 } with { time: processing, row: { ttl: 1s } }");
	db.command("insert test::canary [{ n: 1 }]");
}

pub fn assert_evictor_ran(db: &TestDb) {
	let got = await_ticked(db, "from test::canary", 0, EVICT_TIMEOUT);
	assert_eq!(got, 0, "the canary must drain, or a no-eviction assertion proves nothing");
}

pub fn await_survivor(db: &TestDb, rql: &str, want: usize) {
	let got = await_ticked(db, rql, want, Duration::from_seconds_const((STRADDLE_TTL_SECS / 2) as i64));
	assert_eq!(got, want, "`{rql}` must settle at {want} rows while the younger write is still inside its ttl");
}
