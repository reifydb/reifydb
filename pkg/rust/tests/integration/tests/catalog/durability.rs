// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::value::value::Value;
use reifydb_testing::{
	assert::{ResultSetAssert, column_values},
	db::TestDb,
	prelude::*,
};

const GROUP_AS: &str = "as { from demo::src window tumbling { c: math::count(a) } }";

fn db_with_source() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace demo");
	db.admin("create table demo::src { a: int32 }");
	db
}

fn rejection(db: &TestDb, rql: &str) -> String {
	format!("{:?}", db.try_admin(rql).expect_err("the statement must be rejected"))
}

fn every_eviction_form(eviction: &str) -> [String; 9] {
	[
		format!("create table demo::t {{ a: int32 }} with {{ row: {{ ttl: 1h }}, {eviction} }}"),
		format!(
			"create series demo::s {{ ts: datetime, a: int32 }} with {{ key: ts, row: {{ ttl: 1h }}, {eviction} }}"
		),
		format!(
			"create ringbuffer demo::r {{ a: int32 }} with {{ capacity: 1, row: {{ ttl: 1h }}, {eviction} }}"
		),
		format!(
			"create deferred view demo::v {{ a: int32 }} with {{ row: {{ ttl: 1h }}, {eviction} }} as {{ from demo::src }}"
		),
		format!(
			"create transactional view demo::v {{ a: int32 }} with {{ row: {{ ttl: 1h }}, {eviction} }} as {{ from demo::src }}"
		),
		format!(
			"create deferred ringbuffer view demo::v {{ a: int32 }} with {{ capacity: 1, row: {{ ttl: 1h }}, {eviction} }} as {{ from demo::src }}"
		),
		format!(
			"create transactional ringbuffer view demo::v {{ a: int32 }} with {{ capacity: 1, row: {{ ttl: 1h }}, {eviction} }} as {{ from demo::src }}"
		),
		format!(
			"create deferred series view demo::v {{ ts: datetime, a: int32 }} with {{ key: ts, row: {{ ttl: 1h }}, {eviction} }} as {{ from demo::src }}"
		),
		format!(
			"create deferred windowed view group demo::g {{ c: int64 }} with {{ {eviction}, members: [ {{ view: demo::g1, duration: 1s, row: {{ ttl: 1m }} }} ] }} {GROUP_AS}"
		),
	]
}

#[test]
fn an_unknown_eviction_word_is_rejected_for_every_create_form() {
	// Without the check a misspelled word falls back to silent and subscribers never see the removals.
	let db = db_with_source();
	for rql in every_eviction_form("eviction: { ttl: loud }") {
		let message = rejection(&db, &rql);
		assert!(message.contains("expected 'visible' or 'silent', found `loud`"), "{rql}: {message}");
	}
}

#[test]
fn an_unknown_durability_word_is_rejected_for_every_object_kind() {
	// Without the check a misspelled word silently creates a persistent object.
	let db = db_with_source();
	for rql in [
		"create table demo::t { a: int32 } with { durability: persist }",
		"create series demo::s { ts: datetime, a: int32 } with { key: ts, durability: persist }",
		"create ringbuffer demo::r { a: int32 } with { capacity: 1, durability: persist }",
	] {
		let message = rejection(&db, rql);
		assert!(message.contains("expected 'persistent' or 'volatile', found `persist`"), "{rql}: {message}");
	}
}

fn listed(db: &TestDb, system_table: &str, name: &str) -> Value {
	let result_sets = db.query(&format!("from system::{system_table} filter {{ name == '{name}' }}"));
	let assert = result_sets.assert();
	assert.row_count(1);
	column_values(&result_sets[0], "durability").remove(0)
}

#[test]
fn system_tables_lists_a_volatile_table_as_volatile_and_a_persistent_one_as_persistent() {
	// Without the column a user cannot tell which tables lose their rows on restart.
	let db = db_with_source();
	db.admin("create table demo::mem { a: int32 } with { durability: volatile }");
	assert_eq!(listed(&db, "tables", "mem"), Value::Utf8("volatile".to_string()));
	assert_eq!(listed(&db, "tables", "src"), Value::Utf8("persistent".to_string()));
}

#[test]
fn system_series_lists_a_volatile_series_as_volatile_and_a_persistent_one_as_persistent() {
	// Without the column a user cannot tell which series lose their rows on restart.
	let db = db_with_source();
	db.admin("create series demo::mem { ts: datetime, a: int32 } with { key: ts, durability: volatile }");
	db.admin("create series demo::disk { ts: datetime, a: int32 } with { key: ts }");
	assert_eq!(listed(&db, "series", "mem"), Value::Utf8("volatile".to_string()));
	assert_eq!(listed(&db, "series", "disk"), Value::Utf8("persistent".to_string()));
}

#[test]
fn system_ringbuffers_lists_a_volatile_ringbuffer_as_volatile_and_a_persistent_one_as_persistent() {
	// Without the column a user cannot tell which ring buffers lose their rows on restart.
	let db = db_with_source();
	db.admin("create ringbuffer demo::mem { a: int32 } with { capacity: 4, durability: volatile }");
	db.admin("create ringbuffer demo::disk { a: int32 } with { capacity: 4 }");
	assert_eq!(listed(&db, "ringbuffers", "mem"), Value::Utf8("volatile".to_string()));
	assert_eq!(listed(&db, "ringbuffers", "disk"), Value::Utf8("persistent".to_string()));
}
