// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::expire::evictor::rest::rest_for;

fn ttl(duration: ValueDuration) -> Ttl {
	Ttl {
		duration,
	}
}

fn table_with_hour_ttl() -> TestEngine {
	let test = TestEngine::new();
	test.set_config(ConfigKey::ExpireRest, Value::Bool(true));
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test
}

#[test]
fn a_rest_is_a_tenth_of_the_ttl_between_five_seconds_and_one_hour() {
	// Without the bounds a 1s ttl is walked nonstop and a long ttl keeps expired rows for hours.
	let cases = [
		(ValueDuration::from_seconds_const(1), ValueDuration::from_seconds_const(5)),
		(ValueDuration::from_seconds_const(50), ValueDuration::from_seconds_const(5)),
		(ValueDuration::from_minutes_const(1), ValueDuration::from_seconds_const(6)),
		(ValueDuration::from_hours_const(1), ValueDuration::from_minutes_const(6)),
		(ValueDuration::from_hours_const(10), ValueDuration::from_hours_const(1)),
		(ValueDuration::from_days(7).unwrap(), ValueDuration::from_hours_const(1)),
		(ValueDuration::from_years(1_000).unwrap(), ValueDuration::from_hours_const(1)),
	];
	for (given, expected) in cases {
		assert_eq!(rest_for(&ttl(given)), expected, "wrong rest for a ttl of {given}");
	}
}

#[test]
fn a_finished_object_is_left_alone_until_its_rest_ends() {
	// Without the rest every tick walks all live rows again, and a rest that never ends keeps expired rows.
	let test = table_with_hour_ttl();
	test.command("INSERT test::t [{ v: 1 }]");
	let mut state = EvictorState::default();
	test.mock_clock().advance_secs(59 * 60);
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	test.mock_clock().advance_secs(2 * 60);
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(row_count(&test, "from test::t"), 1, "a resting object must not be walked");

	test.mock_clock().advance_secs(4 * 60);
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(row_count(&test, "from test::t"), 0, "a row that expired during the rest must go right after it");
}

#[test]
fn a_finished_object_is_walked_on_every_tick_when_the_rest_is_switched_off() {
	// The switch must take the whole rest away, otherwise a row can outlive its ttl by a tenth of it.
	let test = table_with_hour_ttl();
	test.set_config(ConfigKey::ExpireRest, Value::Bool(false));
	test.command("INSERT test::t [{ v: 1 }]");
	let mut state = EvictorState::default();
	test.mock_clock().advance_secs(59 * 60);
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	test.mock_clock().advance_secs(2 * 60);
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::t"), 0, "the row expired between two ticks and must be gone");
}

#[test]
fn an_unfinished_pass_never_rests() {
	// A rest in the middle of a backlog leaves expired rows behind while new ones keep arriving.
	let test = table_with_hour_ttl();
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(2));
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }, { v: 5 }]");
	age_past_ttl(&test);
	let storage = table_storage_by_name(test.inner(), "t");
	let hour = ttl(HOUR.to_duration());
	let mut state = EvictorState::default();

	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(row_count(&test, "from test::t"), 1, "precondition: the budget ends before the backlog");
	assert!(!state.is_resting(storage, &hour, test.mock_clock().now()), "a pass cut short must go on");

	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(row_count(&test, "from test::t"), 0);
	assert!(state.is_resting(storage, &hour, test.mock_clock().now()), "a finished pass must rest");
}

#[test]
fn a_changed_ttl_ends_the_rest() {
	// A rest taken for the old ttl must never delay a ttl that was just made shorter.
	let now = DateTime::from_nanos(HOUR_NANOS);
	let week = ttl(ValueDuration::from_days(7).unwrap());
	let minute = ttl(ValueDuration::from_minutes_const(1));
	let mut state = EvictorState::default();

	state.rest(storage(), &week, now);

	assert!(state.is_resting(storage(), &week, now));
	assert!(!state.is_resting(storage(), &minute, now), "the new ttl must be applied on the next tick");
}

#[test]
fn a_dropped_object_leaves_no_rest_behind() {
	// Without the cleanup every dropped table stays in the evictor until the process ends.
	let test = table_with_hour_ttl();
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(state.rests.len(), 1, "precondition: the empty table finished its pass");

	test.admin("drop table test::t;");
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert!(state.rests.is_empty());
}

#[test]
fn a_live_buffered_row_is_never_read_through_the_transaction() {
	// A transaction read of a live row costs a second lookup and makes every update of it a conflict.
	let test = table_with_hour_ttl();
	test.command("INSERT test::t [{ v: 1 }]");
	let engine = test.inner().clone();
	let storage = table_storage_by_name(&engine, "t");
	let live = storage_rows(&engine, storage, false).pop().expect("the insert stored one row");
	let kind = classify_range(&RowKey::full_scan(storage).encode()).expect("a table scan has an entry kind");

	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let store = evictor(engine.clone()).store;
	let scan = scan::scan_expired_resident(
		&mut txn,
		store.commit(),
		kind,
		RowFamily::Table,
		InstantFloor(DateTime::from_nanos(0)),
		&mut RangeCursor::new(),
		10,
	)
	.unwrap();
	assert!(scan.expired.is_empty(), "precondition: the row is still live");

	let mut update = engine.begin_command(IdentityId::system()).unwrap();
	update.set(vec![(live.key, live.bytes.clone())]).unwrap();
	update.commit().unwrap();
	txn.set(vec![(RowKey::new(storage, RowNumber(999)).into(), live.bytes)]).unwrap();
	txn.commit().expect("an update of a live row must not conflict with the expiry scan");
}
